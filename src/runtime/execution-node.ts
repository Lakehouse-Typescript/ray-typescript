import { resolve } from "node:path";
import { pathToFileURL } from "node:url";
import { Worker } from "node:worker_threads";
import type { WorkerConnection } from "../context.js";
import { InvalidArgumentError, toWireError, WorkerCrashedError } from "../errors.js";
import type {
  ActorCreation, ActorInvocation, ExecutionResult, TaskInvocation,
} from "../protocol.js";

// The driver may run from stdin or --eval. Both worker entry points are files.
function fileWorkerOptions() {
  const args = process.execArgv;
  if (!args.some(arg => /^--input[-_]type(?:=|$)/.test(arg))) return {};
  const execArgv = args.filter((arg, i) =>
    !/^--input[-_]type(?:=|$)/.test(arg) && !/^--input[-_]type$/.test(args[i - 1] ?? ""));
  return { execArgv };
}

/** Use the same module names for worker registration and typed task lookup. */
export type ModuleMap<Modules extends object = Record<string, unknown>> = Record<keyof Modules & string, string | URL>;

export function normalizeModules(modules: ModuleMap = {}): Record<string, string> {
  const result: Record<string, string> = Object.assign(Object.create(null) as Record<string, string>, {
    __ray_data: new URL("../workers/data-ops.js", import.meta.url).href,
    __ray_serve: new URL("../workers/serve-replica.js", import.meta.url).href,
    __ray_train: new URL("../workers/train-worker.js", import.meta.url).href,
    __ray_tune: new URL("../workers/tune-worker.js", import.meta.url).href,
  });
  for (const [name, location] of Object.entries(modules)) {
    if (!/^[a-zA-Z0-9_.-]+$/.test(name) || name.startsWith("__ray_") || ["__proto__", "constructor", "prototype"].includes(name)) {
      throw new InvalidArgumentError(`Invalid module name ${name}`);
    }
    const url = location instanceof URL ? location : location.startsWith("file:") ? new URL(location) : pathToFileURL(resolve(location));
    if (url.protocol !== "file:") throw new InvalidArgumentError("Registered modules must be local files");
    result[name] = url.href;
  }
  return result;
}

function crashed(message: string): ExecutionResult {
  return { ok: false, kind: "system", error: toWireError(new WorkerCrashedError(message)) };
}

export interface Executor {
  task(invocation: TaskInvocation): Promise<ExecutionResult>;
  cancel(id: string): Promise<void>;
  createActor(creation: ActorCreation): Promise<ExecutionResult>;
  callActor(invocation: ActorInvocation): Promise<ExecutionResult>;
  killActor(id: string): Promise<void>;
}

class ActorProcess {
  private readonly worker: Worker;
  private readonly calls = new Map<string, (result: ExecutionResult) => void>();
  private resolveReady: ((result: ExecutionResult) => void) | undefined;
  private dead = false;
  readonly ready: Promise<ExecutionResult>;

  constructor(modules: Record<string, string>, creation: ActorCreation, connection?: WorkerConnection) {
    this.ready = new Promise((resolveReady) => { this.resolveReady = resolveReady; });
    this.worker = new Worker(new URL("../workers/worker.js", import.meta.url), {
      ...fileWorkerOptions(),
      workerData: { mode: "actor", modules, creation, connection },
    });
    this.worker.on("message", (message: { type: string; id?: string; result: ExecutionResult }) => {
      if (message.type === "ready") {
        this.resolveReady?.(message.result);
        this.resolveReady = undefined;
      } else if (message.type === "call" && message.id) {
        this.calls.get(message.id)?.(message.result);
        this.calls.delete(message.id);
      }
    });
    this.worker.on("error", (error) => this.fail(error.message));
    this.worker.on("exit", (code) => this.fail(`Actor worker exited with code ${code}`));
  }

  private fail(message: string): void {
    if (this.dead) return;
    this.dead = true;
    const result = crashed(message);
    this.resolveReady?.(result);
    this.resolveReady = undefined;
    for (const resolveCall of this.calls.values()) resolveCall(result);
    this.calls.clear();
  }

  async call(invocation: ActorInvocation): Promise<ExecutionResult> {
    const ready = await this.ready;
    if (!ready.ok) return ready;
    if (this.dead) return crashed("Actor worker is no longer running");
    return new Promise((resolveCall) => {
      this.calls.set(invocation.id, resolveCall);
      try { this.worker.postMessage(invocation); }
      catch (error) {
        this.calls.delete(invocation.id);
        resolveCall(crashed(error instanceof Error ? error.message : String(error)));
      }
    });
  }

  async close(): Promise<void> {
    this.fail("Actor was stopped");
    await this.worker.terminate();
  }
}

export class ExecutionNode implements Executor {
  private readonly tasks = new Map<string, { worker: Worker; finish: (result: ExecutionResult) => void }>();
  private readonly actors = new Map<string, ActorProcess>();
  private readonly cancelledTasks = new Set<string>();
  private readonly stoppedActors = new Set<string>();
  private closed = false;
  readonly modules: Record<string, string>;

  constructor(modules: ModuleMap = {}, private connection?: WorkerConnection) {
    this.modules = normalizeModules(modules);
  }

  setConnection(connection: WorkerConnection): void { this.connection = connection; }

  async task(invocation: TaskInvocation): Promise<ExecutionResult> {
    if (this.closed || this.cancelledTasks.has(invocation.id)) return crashed("Task was stopped");
    if (this.tasks.has(invocation.id)) return crashed("Task is already running");
    let worker: Worker;
    try {
      worker = new Worker(new URL("../workers/worker.js", import.meta.url), {
        ...fileWorkerOptions(),
        workerData: { mode: "task", modules: this.modules, invocation, connection: this.connection },
      });
    } catch (error) {
      return crashed(error instanceof Error ? error.message : String(error));
    }
    return new Promise((resolveTask) => {
      let finished = false;
      const finish = (result: ExecutionResult): void => {
        if (finished) return;
        finished = true;
        this.tasks.delete(invocation.id);
        void worker.terminate().then(() => resolveTask(result), () => resolveTask(result));
      };
      this.tasks.set(invocation.id, { worker, finish });
      worker.on("message", (message: { type: string; result: ExecutionResult }) => {
        if (message.type === "result") finish(message.result);
      });
      worker.on("error", (error) => finish(crashed(error.message)));
      worker.on("exit", (code) => finish(crashed(`Task worker exited with code ${code}`)));
    });
  }

  async cancel(id: string): Promise<void> {
    this.cancelledTasks.add(id);
    const task = this.tasks.get(id);
    if (!task) return;
    task.finish(crashed("Task worker was stopped"));
    await task.worker.terminate();
  }

  async createActor(creation: ActorCreation): Promise<ExecutionResult> {
    if (this.closed || this.stoppedActors.has(creation.id)) return crashed("Actor was stopped");
    if (this.actors.has(creation.id)) return crashed("Actor already exists");
    let actor: ActorProcess;
    try { actor = new ActorProcess(this.modules, creation, this.connection); }
    catch (error) { return crashed(error instanceof Error ? error.message : String(error)); }
    this.actors.set(creation.id, actor);
    const result = await actor.ready;
    if (!result.ok && this.actors.get(creation.id) === actor) {
      this.actors.delete(creation.id);
      await actor.close();
    }
    return result;
  }

  async callActor(invocation: ActorInvocation): Promise<ExecutionResult> {
    const actor = this.actors.get(invocation.actorId);
    return actor ? actor.call(invocation) : crashed("Actor worker was not found");
  }

  async killActor(id: string): Promise<void> {
    this.stoppedActors.add(id);
    const actor = this.actors.get(id);
    if (!actor) return;
    this.actors.delete(id);
    await actor.close();
  }

  async close(): Promise<void> {
    this.closed = true;
    const actorIds = [...this.actors.keys()];
    await Promise.all([...this.tasks.values()].map(async (task) => {
      task.finish(crashed("Node was stopped"));
      await task.worker.terminate();
    }));
    await Promise.all(actorIds.map((id) => this.killActor(id)));
  }
}

