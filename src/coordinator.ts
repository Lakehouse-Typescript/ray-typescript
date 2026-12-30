import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import {
  ActorDiedError, fromWireError, GetTimeoutError, InvalidArgumentError, NodeLostError,
  ObjectNotFoundError, TaskCancelledError, TaskExecutionError, UnavailableError,
} from "./errors.js";
import { ObjectStore, validateTimeout } from "./runtime/object-store.js";
import { PendingTasks } from "./runtime/pending-tasks.js";
import { placeBundles, validatePlacement } from "./placement.js";
import { adjust, fits, requiredResources, validateActorOptions, validateTaskOptions } from "./runtime/resources.js";
import { remoteDispatch } from "./rpc.js";
import { TaskHistory } from "./runtime/task-history.js";
import type { Executor } from "./runtime/execution-node.js";
import type {
  ActorCall, ActorState, ActorSubmission, ClusterState, ExecutionResult, NodeRegistration,
  NodeState, PlacementGroupRequest, PlacementGroupState, PlacementStrategy, Resources, RpcDispatch, RpcMethod, RpcParams, RpcResult, TaskState,
  TaskSubmission, WireArgument, WorkDefinition,
} from "./protocol.js";

interface ClusterNode {
  id: string;
  session: string;
  address?: string;
  resources: Resources;
  available: Resources;
  modules: string[];
  executor: Executor;
  controller: AbortController;
  alive: boolean;
  local: boolean;
  lastHeartbeat: number;
}

interface Job extends TaskState {
  sessionId: string;
  kind: "task" | "actor";
  resolvedArgs?: string[];
  definition?: WorkDefinition;
  options?: TaskSubmission["options"];
  method?: string;
  controller: AbortController;
  node?: ClusterNode;
  reservation?: Resources;
  ledger?: Resources;
  yielded?: { cpu: number; waits: number };
}

interface Actor extends ActorState {
  sessionId: string;
  request: Pick<ActorSubmission, "definition" | "options">;
  resolvedArgs?: string[];
  controller: AbortController;
  node?: ClusterNode;
  reservation?: Resources;
  ledger?: Resources;
  cleaning?: boolean;
  queue: string[];
  queueHead: number;
  scheduled: boolean;
  running: Set<Job>;
  generation: number;
  deadError?: Error;
}

interface BundleAssignment { node: ClusterNode; available: Resources }

interface PlacementGroup {
  id: string;
  sessionId: string;
  namespace: string;
  name?: string;
  lifetime: "owned" | "detached";
  strategy: PlacementStrategy;
  bundles: Resources[];
  assignments: (BundleAssignment | undefined)[];
  state: PlacementGroupState["state"];
}

interface Selection { node: ClusterNode; ledger: Resources }

function remoteExecutor(address: string, token: string, signal: AbortSignal): Executor {
  const dispatch = remoteDispatch(address, token, signal);
  return {
    task: (params) => dispatch("execute.task", params),
    cancel: async (id) => { await dispatch("execute.cancel", { id }); },
    createActor: (params) => dispatch("execute.actor.create", params),
    callActor: (params) => dispatch("execute.actor.call", params),
    killActor: async (id) => { await dispatch("execute.actor.kill", { id }); },
  };
}

function validateDefinition(definition: WorkDefinition): void {
  if (!definition || typeof definition.module !== "string" || !definition.module ||
      typeof definition.exportName !== "string" || !definition.exportName) {
    throw new InvalidArgumentError("A module and export name are required");
  }
}

function validateArgs(args: WireArgument[]): void {
  if (!Array.isArray(args) || args.some((arg) => !arg || (
    !("value" in arg && typeof arg.value === "string") &&
    !("ref" in arg && typeof arg.ref === "string")
  ))) throw new InvalidArgumentError("Invalid arguments");
}

function executionId(id: string, generation: number): string { return `${id}/${generation}`; }

function nameKey(namespace: string, name: string): string {
  return JSON.stringify([namespace, name]);
}

function executionError(result: Extract<ExecutionResult, { ok: false }>): Error {
  const cause = fromWireError(result.error);
  return result.kind === "application" ? new TaskExecutionError(cause.message, { cause }) : cause;
}

export interface CoordinatorOptions {
  localOnly?: boolean;
  token: string;
  maxObjectMemoryBytes?: number;
  maxTaskHistory?: number;
  nodeTimeoutMs?: number;
}

export class Coordinator {
  readonly id = randomUUID();
  private readonly store: ObjectStore;
  private readonly nodes = new Map<string, ClusterNode>();
  private readonly sessions = new Map<string, string>();
  private readonly tasks = new Map<string, Job>();
  private readonly history: TaskHistory;
  private readonly pendingTasks = new PendingTasks<Job>();
  private readonly actors = new Map<string, Actor>();
  private readonly pendingActors = new Set<Actor>();
  private readonly names = new Map<string, string>();
  private readonly groups = new Map<string, PlacementGroup>();
  private readonly groupNames = new Map<string, string>();
  private readonly groupListeners = new Set<() => void>();
  private readonly resumes = new Map<Job, {
    node: ClusterNode; cpu: number; resolve: () => void; reject: (error: Error) => void;
  }>();
  private readonly timer: NodeJS.Timeout;
  private readonly localOnly: boolean;
  private readonly nodeTimeoutMs: number;
  private readonly token: string;
  private scheduled = false;
  private closed = false;
  private round = 0;

  constructor(options: CoordinatorOptions) {
    this.localOnly = options.localOnly === true;
    this.token = options.token;
    this.store = new ObjectStore(options.maxObjectMemoryBytes);
    this.history = new TaskHistory(options.maxTaskHistory);
    this.nodeTimeoutMs = options.nodeTimeoutMs ?? 15_000;
    if (!Number.isSafeInteger(this.nodeTimeoutMs) || this.nodeTimeoutMs < 1_000) {
      throw new InvalidArgumentError("nodeTimeoutMs must be at least 1000");
    }
    this.timer = setInterval(() => {
      const now = Date.now();
      for (const node of this.nodes.values()) {
        if (node.alive && !node.local && now - node.lastHeartbeat > this.nodeTimeoutMs) this.loseNode(node);
      }
    }, Math.max(250, Math.floor(this.nodeTimeoutMs / 3)));
    this.timer.unref();
  }

  addLocalNode(id: string, executor: Executor, resources: Resources, modules: string[]): void {
    this.nodes.set(id, {
      id, session: randomUUID(), resources: { ...resources }, available: { ...resources },
      modules, executor, controller: new AbortController(), alive: true, local: true, lastHeartbeat: Date.now(),
    });
    this.schedule();
  }

  readonly dispatch: RpcDispatch = async <M extends RpcMethod>(method: M, params: RpcParams<M>): Promise<RpcResult<M>> => {
    if (this.closed) throw new UnavailableError("Cluster is closed");
    return await this.handle(method, params) as RpcResult<M>;
  };

  private async handle(method: RpcMethod, params: unknown): Promise<unknown> {
    switch (method) {
      case "session.open": {
        const p = params as RpcParams<"session.open">;
        if (!p.id || !p.namespace || this.sessions.has(p.id)) throw new InvalidArgumentError("Invalid session");
        this.sessions.set(p.id, p.namespace);
        return { clusterId: this.id };
      }
      case "session.close": {
        const { id } = params as RpcParams<"session.close">;
        if (!this.sessions.delete(id)) return null;
        await Promise.all([...this.tasks.values()]
          .filter((task) => task.sessionId === id).map((task) => this.cancelTask(task)));
        await Promise.all([...this.actors.values()]
          .filter((actor) => actor.sessionId === id && actor.request.options.lifetime !== "detached")
          .map((actor) => this.killActor(actor)));
        await Promise.all([...this.groups.values()]
          .filter((group) => group.sessionId === id && group.lifetime !== "detached")
          .map((group) => this.removeGroup(group)));
        return null;
      }
      case "object.put": {
        const p = params as RpcParams<"object.put">;
        this.store.create(p.id);
        this.store.complete(p.id, p.value);
        return null;
      }
      case "object.get": {
        const p = params as RpcParams<"object.get">;
        return this.blocking(p.callerTaskId, [p.id], (signal) => this.store.get(p.id, p.timeoutMs, signal));
      }
      case "object.getMany": {
        const p = params as RpcParams<"object.getMany">;
        return this.blocking(p.callerTaskId, p.ids, (signal) => this.store.getMany(p.ids, p.timeoutMs, signal));
      }
      case "object.wait": {
        const p = params as RpcParams<"object.wait">;
        return this.blocking(p.callerTaskId, p.ids, (signal) => this.store.wait(p.ids, p.numReturns, p.timeoutMs, signal));
      }
      case "task.submit": this.submitTask(params as TaskSubmission); return null;
      case "task.sleep": {
        const p = params as RpcParams<"task.sleep">;
        if (!Number.isSafeInteger(p.durationMs) || p.durationMs < 0 || p.durationMs > 2_147_483_647) {
          throw new InvalidArgumentError("durationMs must be a nonnegative 32-bit integer");
        }
        await this.blocking(p.callerTaskId, [], async (signal) => {
          await delay(p.durationMs, undefined, signal ? { signal } : undefined);
        }, true);
        return null;
      }
      case "task.cancel": {
        const task = this.tasks.get((params as RpcParams<"task.cancel">).id);
        if (task) await this.cancelTask(task);
        return null;
      }
      case "actor.create": this.createActor(params as ActorSubmission); return null;
      case "actor.call": this.callActor(params as ActorCall); return null;
      case "actor.lookup": {
        const p = params as RpcParams<"actor.lookup">;
        const id = this.names.get(nameKey(p.namespace, p.name));
        if (!id) throw new ObjectNotFoundError(`Actor ${p.name} was not found in namespace ${p.namespace}`);
        return id;
      }
      case "actor.kill": {
        const actor = this.actors.get((params as RpcParams<"actor.kill">).id);
        if (!actor) throw new ObjectNotFoundError("Actor was not found");
        await this.killActor(actor);
        return null;
      }
      case "placement.create": this.createGroup(params as PlacementGroupRequest); return null;
      case "placement.ready": {
        const p = params as RpcParams<"placement.ready">;
        await this.groupReady(p.id, p.timeoutMs);
        return null;
      }
      case "placement.remove": {
        const group = this.groups.get((params as RpcParams<"placement.remove">).id);
        if (!group) throw new ObjectNotFoundError("Placement group was not found");
        await this.removeGroup(group);
        return null;
      }
      case "placement.lookup": {
        const p = params as RpcParams<"placement.lookup">;
        const id = this.groupNames.get(nameKey(p.namespace, p.name));
        if (!id) throw new ObjectNotFoundError("Placement group was not found");
        return id;
      }
      case "cluster.state": return this.state();
      case "node.register": {
        this.registerNode(params as NodeRegistration);
        return { heartbeatIntervalMs: Math.max(250, Math.floor(this.nodeTimeoutMs / 3)) };
      }
      case "node.heartbeat": {
        const p = params as RpcParams<"node.heartbeat">;
        const node = this.nodes.get(p.id);
        if (!node?.alive || node.local || node.session !== p.session) throw new NodeLostError("Node lease has expired");
        node.lastHeartbeat = Date.now();
        return null;
      }
      case "node.unregister": {
        const p = params as RpcParams<"node.unregister">;
        const node = this.nodes.get(p.id);
        if (node?.alive && !node.local && node.session === p.session) this.loseNode(node);
        return null;
      }
      default: throw new InvalidArgumentError(`Unknown RPC method ${String(method)}`);
    }
  }

  private async blocking<T>(
    callerId: string | undefined,
    ids: string[],
    operation: (signal?: AbortSignal) => Promise<T>,
    forceYield = false,
  ): Promise<T> {
    const task = callerId ? this.tasks.get(callerId) : undefined;
    if (!task || task.kind !== "task" || task.state !== "RUNNING" || !task.node || !task.reservation ||
        (!forceYield && !ids.some((id) => this.store.isPending(id)))) {
      return operation(undefined);
    }
    const cpu = task.reservation.CPU ?? 0;
    if (cpu > 0) {
      task.yielded = { cpu, waits: 0 };
      task.reservation.CPU = 0;
      if (task.node.alive) adjust(task.ledger ?? task.node.available, { CPU: cpu }, 1);
      this.schedule();
    }
    const yielded = task.yielded;
    if (!yielded) return operation(task.controller.signal);
    // Concurrent gets share one CPU reservation. A previous wait may already
    // be queued to reacquire it when another wait arrives from the worker.
    yielded.waits++;
    const previous = this.resumes.get(task);
    if (previous) {
      this.resumes.delete(task);
      previous.resolve();
    }
    try {
      return await operation(task.controller.signal);
    } finally {
      // Return early completions immediately (e.g. Promise.race). Reclaiming
      // the CPU before the last wait can strand the remaining children.
      if (--yielded.waits === 0 && task.yielded === yielded) {
        await this.resumeTask(task, yielded.cpu);
      }
    }
  }

  private resumeTask(task: Job, cpu: number): Promise<void> {
    const node = task.node;
    if (!node || !node.alive || task.state !== "RUNNING") {
      return Promise.reject(new TaskCancelledError("Calling task is no longer running"));
    }
    return new Promise<void>((resolve, reject) => {
      this.resumes.set(task, { node, cpu, resolve, reject });
      this.schedule();
    });
  }

  private stopWaiting(task: Job): void {
    delete task.yielded;
    const resume = this.resumes.get(task);
    if (resume) {
      this.resumes.delete(task);
      resume.reject(new TaskCancelledError("Calling task is no longer running"));
    }
  }

  private checkSession(id: string): string {
    const namespace = this.sessions.get(id);
    if (!namespace) throw new UnavailableError("Session is closed");
    return namespace;
  }

  private checkModule(module: string): void {
    if (this.localOnly && ![...this.nodes.values()].some(node => node.modules.includes(module))) {
      throw new InvalidArgumentError("Unknown local module: " + module);
    }
  }

  private submitTask(request: TaskSubmission): void {
    this.checkSession(request.sessionId);
    validateDefinition(request.definition);
    this.checkModule(request.definition.module);
    validateArgs(request.args);
    validateTaskOptions(request.options);
    this.checkGroupOptions(request.options, requiredResources(request.options, 1));
    this.store.create(request.id);
    const task: Job = {
      id: request.id, state: "WAITING_FOR_ARGS", attempt: 0, kind: "task",
      sessionId: request.sessionId, definition: request.definition,
      options: request.options, controller: new AbortController(),
    };
    this.tasks.set(task.id, task);
    this.history.track(task);
    const lost = this.lostAffinity(request.options);
    if (lost) return this.failTask(task, lost);
    void this.prepare(task, request.args);
  }

  private async resolveArgs(args: WireArgument[], signal: AbortSignal): Promise<string[]> {
    const ids: string[] = [];
    for (const arg of args) if (!("value" in arg)) ids.push(arg.ref);
    const values = ids.length ? await this.store.getMany(ids, undefined, signal) : [];
    let index = 0;
    return args.map((arg) => "value" in arg ? arg.value : values[index++]!);
  }

  private async prepare(task: Job, args: WireArgument[]): Promise<void> {
    try {
      const resolved = await this.resolveArgs(args, task.controller.signal);
      if (task.state !== "WAITING_FOR_ARGS") return;
      task.resolvedArgs = resolved;
      task.state = "PENDING";
      if (task.actorId) this.scheduleCalls(this.actors.get(task.actorId)!);
      else if (this.pendingTasks.add(task, task.definition!.module, task.options!)) this.schedule();
    } catch (error) {
      if (task.state === "WAITING_FOR_ARGS") this.failTask(task, error);
    }
  }

  private createActor(request: ActorSubmission): void {
    const namespace = request.options.namespace ?? this.checkSession(request.sessionId);
    this.checkSession(request.sessionId);
    validateDefinition(request.definition);
    this.checkModule(request.definition.module);
    validateArgs(request.args);
    validateActorOptions(request.options);
    this.checkGroupOptions(request.options, requiredResources(request.options, 1));
    if (this.actors.has(request.id)) throw new InvalidArgumentError("Actor already exists");
    const key = request.options.name ? nameKey(namespace, request.options.name) : undefined;
    if (key && this.names.has(key)) throw new InvalidArgumentError(`Actor ${request.options.name} already exists`);
    const actor: Actor = {
      id: request.id, state: "PENDING", namespace, restarts: 0, sessionId: request.sessionId,
      request: { options: request.options, definition: request.definition }, controller: new AbortController(),
      queue: [], queueHead: 0, scheduled: false, running: new Set(), generation: 0,
      ...(request.options.name ? { name: request.options.name } : {}),
    };
    this.actors.set(actor.id, actor);
    if (key) this.names.set(key, actor.id);
    const lost = this.lostAffinity(request.options);
    if (lost) return this.endActor(actor, new ActorDiedError(lost.message, { cause: lost }));
    void this.resolveArgs(request.args, actor.controller.signal).then((args) => {
      if (actor.state === "DEAD") return;
      actor.resolvedArgs = args;
      this.pendingActors.add(actor);
      this.schedule();
    }, (error: unknown) => this.endActor(actor, new ActorDiedError("Actor arguments failed", { cause: error })));
  }

  private callActor(request: ActorCall): void {
    this.checkSession(request.sessionId);
    validateArgs(request.args);
    if (typeof request.method !== "string" || !request.method ||
        ["constructor", "__proto__", "prototype"].includes(request.method)) {
      throw new InvalidArgumentError("Invalid actor method");
    }
    const actor = this.actors.get(request.actorId);
    if (!actor) throw new ObjectNotFoundError("Actor was not found");
    this.store.create(request.id);
    const task: Job = {
      id: request.id, state: "WAITING_FOR_ARGS", attempt: 0, kind: "actor",
      actorId: actor.id, sessionId: request.sessionId, method: request.method,
      controller: new AbortController(),
    };
    this.tasks.set(task.id, task);
    this.history.track(task);
    if (actor.state === "DEAD") {
      this.failTask(task, actor.deadError ?? new ActorDiedError("Actor is dead"));
      return;
    }
    actor.queue.push(task.id);
    void this.prepare(task, request.args);
  }

  private createGroup(request: PlacementGroupRequest): void {
    const namespace = request.options.namespace ?? this.checkSession(request.sessionId);
    this.checkSession(request.sessionId);
    validatePlacement(request.bundles, request.options);
    if (this.groups.has(request.id)) throw new InvalidArgumentError("Placement group already exists");
    const key = request.options.name ? nameKey(namespace, request.options.name) : undefined;
    if (key && this.groupNames.has(key)) throw new InvalidArgumentError("Placement group name already exists");
    const group: PlacementGroup = {
      id: request.id, sessionId: request.sessionId, namespace, lifetime: request.options.lifetime ?? "owned",
      strategy: request.options.strategy ?? "PACK", bundles: request.bundles.map((bundle) => ({ ...bundle })),
      assignments: Array.from({ length: request.bundles.length }, () => undefined), state: "PENDING",
      ...(request.options.name ? { name: request.options.name } : {}),
    };
    this.groups.set(group.id, group);
    if (key) this.groupNames.set(key, group.id);
    this.schedule();
  }

  private checkGroupOptions(options: TaskSubmission["options"], required: Resources): void {
    if (!options.placementGroupId) return;
    const group = this.groups.get(options.placementGroupId);
    if (!group || group.state === "REMOVED") throw new ObjectNotFoundError("Placement group was not found");
    const index = options.bundleIndex ?? -1;
    if (index >= group.bundles.length || !(index < 0
      ? group.bundles.some((bundle) => fits(bundle, required))
      : fits(group.bundles[index]!, required))) {
      throw new InvalidArgumentError("Requested resources do not fit a placement group bundle");
    }
  }

  private notifyGroups(): void {
    for (const listener of [...this.groupListeners]) listener();
  }

  private async groupReady(id: string, timeoutMs?: number): Promise<void> {
    validateTimeout(timeoutMs);
    const group = this.groups.get(id);
    if (!group || group.state === "REMOVED") throw new ObjectNotFoundError("Placement group was not found");
    if (group.state === "CREATED") return;
    await new Promise<void>((resolve, reject) => {
      let timer: NodeJS.Timeout | undefined;
      const cleanup = (): void => {
        this.groupListeners.delete(check);
        if (timer) clearTimeout(timer);
      };
      const check = (): void => {
        if (group.state === "CREATED") { cleanup(); resolve(); }
        else if (group.state === "REMOVED") {
          cleanup(); reject(new ObjectNotFoundError("Placement group was removed"));
        }
      };
      this.groupListeners.add(check);
      if (timeoutMs !== undefined) timer = setTimeout(() => {
        cleanup(); reject(new GetTimeoutError("Timed out waiting for placement group"));
      }, Math.min(timeoutMs, 2_147_483_647));
    });
  }

  private async removeGroup(group: PlacementGroup): Promise<void> {
    if (group.state === "REMOVED") return;
    group.state = "REMOVED";
    if (group.name) this.groupNames.delete(nameKey(group.namespace, group.name));
    this.notifyGroups();
    await Promise.all([...this.tasks.values()]
      .filter((task) => task.options?.placementGroupId === group.id).map((task) => this.cancelTask(task)));
    await Promise.all([...this.actors.values()]
      .filter((actor) => actor.request.options.placementGroupId === group.id).map((actor) => this.killActor(actor)));
    for (let index = 0; index < group.assignments.length; index++) {
      const assignment = group.assignments[index];
      if (assignment?.node.alive) adjust(assignment.node.available, group.bundles[index]!, 1);
      group.assignments[index] = undefined;
    }
    this.schedule();
  }

  private placeGroups(): void {
    for (const group of this.groups.values()) {
      if (group.state !== "PENDING" && group.state !== "RESCHEDULING") continue;
      const fixed = group.assignments.map((assignment) => assignment?.node.id);
      const nodes = [...this.nodes.values()].filter((node) => node.alive);
      const placement = placeBundles(group.bundles, nodes, fixed, group.strategy);
      if (!placement) continue;
      for (let index = 0; index < placement.length; index++) {
        if (group.assignments[index]) continue;
        const node = this.nodes.get(placement[index]!)!;
        const bundle = group.bundles[index]!;
        adjust(node.available, bundle, -1);
        group.assignments[index] = { node, available: { ...bundle } };
      }
      group.state = "CREATED";
      this.notifyGroups();
    }
  }

  private registerNode(registration: NodeRegistration): void {
    const { id, session, address, resources, modules } = registration;
    if (!id || !session || !address || !resources || !Array.isArray(modules) ||
        modules.some((module) => typeof module !== "string") ||
        !Number.isFinite(resources.CPU) || !Number.isFinite(resources.GPU) ||
        Object.entries(resources).some(([key, value]) => !key || !Number.isFinite(value) || value < 0 ||
          ["__proto__", "constructor", "prototype"].includes(key))) {
      throw new InvalidArgumentError("Invalid node registration");
    }
    const existing = this.nodes.get(id);
    if (existing?.alive) {
      if (existing.session !== session || existing.local) throw new InvalidArgumentError("Node ID already exists");
      existing.lastHeartbeat = Date.now();
      return;
    }
    const controller = new AbortController();
    const node: ClusterNode = {
      id, session, address, resources: { ...resources }, available: { ...resources }, modules: [...modules],
      executor: remoteExecutor(address, this.token, controller.signal), controller,
      alive: true, local: false, lastHeartbeat: Date.now(),
    };
    this.nodes.set(id, node);
    this.schedule();
  }

  private lostAffinity(options: TaskSubmission["options"]): NodeLostError | undefined {
    if (options.nodeId && !options.softNodeAffinity && this.nodes.get(options.nodeId)?.alive === false) {
      return new NodeLostError(`Node ${options.nodeId} was lost`);
    }
    return undefined;
  }

  private loseNode(node: ClusterNode): void {
    if (!node.alive) return;
    node.alive = false;
    node.controller.abort();
    for (const group of this.groups.values()) {
      if (group.state === "REMOVED") continue;
      let changed = false;
      for (let index = 0; index < group.assignments.length; index++) {
        if (group.assignments[index]?.node === node) {
          group.assignments[index] = undefined;
          changed = true;
        }
      }
      if (changed) group.state = "RESCHEDULING";
    }
    if (node.local) this.notifyGroups();
    const lost = new NodeLostError(`Node ${node.id} was lost`);
    for (const task of this.tasks.values()) {
      if (task.options?.nodeId === node.id && !task.options.softNodeAffinity) this.failTask(task, lost);
    }
    for (const actor of this.actors.values()) {
      const options = actor.request.options;
      if (options.nodeId === node.id && !options.softNodeAffinity) {
        this.endActor(actor, new ActorDiedError(lost.message, { cause: lost }));
      } else if (actor.node === node && actor.state !== "DEAD") {
        this.actorLost(actor, lost);
      }
    }
    this.schedule();
  }

  private schedule(): void {
    if (this.scheduled || this.closed) return;
    this.scheduled = true;
    queueMicrotask(() => {
      this.scheduled = false;
      if (this.closed) return;
      for (const [task, resume] of this.resumes) {
        const { node, cpu } = resume;
        if (!node.alive || task.state !== "RUNNING" || task.node !== node) {
          this.resumes.delete(task);
          delete task.yielded;
          resume.reject(new NodeLostError("Calling task is no longer running"));
        } else if (fits(task.ledger ?? node.available, { CPU: cpu })) {
          this.resumes.delete(task);
          adjust(task.ledger ?? node.available, { CPU: cpu }, -1);
          task.reservation!.CPU = cpu;
          delete task.yielded;
          resume.resolve();
        }
      }
      this.placeGroups();
      this.pendingTasks.drain((task) => {
        const required = requiredResources(task.options!, 1);
        const selection = this.selectNode(task.definition!.module, required, task.options!);
        if (!selection) return false;
        const { node, ledger } = selection;
        adjust(ledger, required, -1);
        task.ledger = ledger;
        task.node = node;
        task.reservation = required;
        task.state = "RUNNING";
        task.nodeId = node.id;
        task.attempt++;
        void this.runTask(task, node);
        return true;
      });
      for (const actor of this.pendingActors) {
        if (actor.cleaning) continue;
        const options = actor.request.options;
        const required = requiredResources(options, 1);
        const selection = this.selectNode(actor.request.definition.module, required, options);
        if (!selection) continue;
        this.pendingActors.delete(actor);
        const { node, ledger } = selection;
        const held = requiredResources({ ...options, numCpus: options.numCpus ?? 0 }, 0);
        adjust(ledger, held, -1);
        actor.ledger = ledger;
        actor.node = node;
        actor.nodeId = node.id;
        actor.reservation = held;
        actor.state = "CREATING";
        const generation = ++actor.generation;
        void this.startActor(actor, node, generation);
      }
    });
  }

  // Actor calls use the actor's existing reservation. Only this queue needs
  // waking when an argument settles, a call is cancelled or a slot opens.
  private scheduleCalls(actor: Actor): void {
    if (this.closed || actor.scheduled || actor.state !== "ALIVE" || actor.queueHead === actor.queue.length) return;
    actor.scheduled = true;
    queueMicrotask(() => {
      actor.scheduled = false;
      if (this.closed || actor.state !== "ALIVE" || !actor.node) return;
      const limit = actor.request.options.maxConcurrency ?? 1;
      while (actor.running.size < limit && actor.queueHead < actor.queue.length) {
        const task = this.tasks.get(actor.queue[actor.queueHead]!);
        if (task && task.state !== "PENDING") break;
        actor.queueHead++;
        if (!task) continue; // Cancelled or failed while waiting for arguments.
        actor.running.add(task);
        task.state = "RUNNING";
        task.nodeId = actor.node.id;
        task.attempt++;
        void this.runActorCall(actor, task, actor.node, actor.generation);
      }
      // Avoid shifting the entire backlog on every call.
      if (actor.queueHead === actor.queue.length ||
          (actor.queueHead >= 1024 && actor.queueHead * 2 >= actor.queue.length)) {
        actor.queue = actor.queue.slice(actor.queueHead);
        actor.queueHead = 0;
      }
    });
  }

  private selectNode(module: string, required: Resources, options: TaskSubmission["options"]): Selection | undefined {
    if (options.placementGroupId) {
      const group = this.groups.get(options.placementGroupId);
      if (group?.state !== "CREATED") return undefined;
      const index = options.bundleIndex ?? -1;
      const candidates = group.assignments.filter((assignment, position): assignment is BundleAssignment =>
        !!assignment && (index < 0 || index === position) && assignment.node.alive &&
        assignment.node.modules.includes(module) && fits(assignment.available, required));
      const selected = candidates.length ? candidates[this.round++ % candidates.length] : undefined;
      return selected ? { node: selected.node, ledger: selected.available } : undefined;
    }
    const candidates = [...this.nodes.values()].filter((node) => node.alive && node.modules.includes(module) && fits(node.available, required));
    if (options.nodeId) {
      const preferred = candidates.find((node) => node.id === options.nodeId);
      if (preferred || !options.softNodeAffinity) return preferred ? { node: preferred, ledger: preferred.available } : undefined;
    }
    if (!candidates.length) return undefined;
    candidates.sort((a, b) => {
      const score = (node: ClusterNode): number => {
        const cpu = node.resources.CPU ?? 0;
        return cpu ? 1 - (node.available.CPU ?? 0) / cpu : 0;
      };
      return score(a) - score(b);
    });
    const best = candidates[0]!;
    const cpu = best.resources.CPU ?? 0;
    const score = cpu ? 1 - (best.available.CPU ?? 0) / cpu : 0;
    const tied = candidates.filter((node) => {
      const total = node.resources.CPU ?? 0;
      return Math.abs((total ? 1 - (node.available.CPU ?? 0) / total : 0) - score) < 1e-9;
    });
    const selected = tied[this.round++ % tied.length];
    return selected ? { node: selected, ledger: selected.available } : undefined;
  }

  private async onNode<T>(node: ClusterNode, operation: () => Promise<T>): Promise<T> {
    if (!node.alive) throw new NodeLostError(`Node ${node.id} was lost`);
    const signal = node.controller.signal;
    return new Promise<T>((resolve, reject) => {
      const lost = (): void => reject(new NodeLostError(`Node ${node.id} was lost`));
      signal.addEventListener("abort", lost, { once: true });
      void operation().then((value) => {
        signal.removeEventListener("abort", lost);
        resolve(value);
      }, (error: unknown) => {
        signal.removeEventListener("abort", lost);
        if (!node.local && error instanceof UnavailableError && node.alive) this.loseNode(node);
        reject(error);
      });
    });
  }

  private async runTask(task: Job, node: ClusterNode): Promise<void> {
    try {
      const result = await this.onNode(node, () => node.executor.task({
        id: executionId(task.id, task.attempt), definition: task.definition!, args: task.resolvedArgs!,
        context: {
          clusterId: this.id, sessionId: task.sessionId, namespace: this.sessions.get(task.sessionId) ?? "default",
          nodeId: node.id, taskId: task.id, attempt: task.attempt,
          ...(task.options?.placementGroupId ? { placementGroupId: task.options.placementGroupId } : {}),
          ...(task.options?.captureChildTasks ? { captureChildTasks: true } : {}),
        },
      }));
      if (task.state !== "RUNNING") return;
      if (result.ok) {
        this.completeTask(task, result.value);
      } else if ((result.kind === "system" || task.options?.retryExceptions) && this.canRetry(task.attempt, task.options?.maxRetries ?? 3)) {
        task.state = "PENDING";
      } else {
        this.failTask(task, executionError(result));
      }
    } catch (error) {
      if (task.state === "RUNNING") {
        if (this.canRetry(task.attempt, task.options?.maxRetries ?? 3)) task.state = "PENDING";
        else this.failTask(task, error);
      }
    } finally {
      task.controller.abort();
      if (task.reservation && node.alive) adjust(task.ledger ?? node.available, task.reservation, 1);
      delete task.reservation;
      delete task.ledger;
      delete task.node;
      if (task.state === "PENDING") {
        this.stopWaiting(task);
        delete task.nodeId;
        task.controller = new AbortController();
        this.pendingTasks.add(task, task.definition!.module, task.options!);
      }
      this.schedule();
    }
  }

  private canRetry(attempt: number, maxRetries: number): boolean {
    return maxRetries === -1 || attempt <= maxRetries;
  }

  private finishTask(task: Job, state: "SUCCEEDED" | "FAILED" | "CANCELLED"): void {
    const queued = task.state !== "RUNNING";
    task.state = state;
    if (task.yielded) this.stopWaiting(task);
    this.tasks.delete(task.id);
    this.pendingTasks.delete(task);
    this.history.finish(task);
    if (queued && task.actorId) this.scheduleCalls(this.actors.get(task.actorId)!);
  }

  private completeTask(task: Job, value: string): void {
    // Storage failure is terminal. Running user code again could repeat side effects.
    const stored = this.store.complete(task.id, value);
    this.finishTask(task, stored ? "SUCCEEDED" : "FAILED");
  }

  private failTask(task: Job, error: unknown): void {
    if (!this.tasks.has(task.id)) return;
    this.finishTask(task, "FAILED");
    task.controller.abort();
    this.store.fail(task.id, error);
  }

  private async cancelTask(task: Job): Promise<void> {
    if (!this.tasks.has(task.id)) return;
    const running = task.state === "RUNNING";
    this.finishTask(task, "CANCELLED");
    task.controller.abort();
    this.store.fail(task.id, new TaskCancelledError(`Task ${task.id} was cancelled`));
    if (running && task.kind === "task" && task.node) await task.node.executor.cancel(executionId(task.id, task.attempt)).catch(() => {});
  }

  private async startActor(actor: Actor, node: ClusterNode, generation: number): Promise<void> {
    try {
      const result = await this.onNode(node, () => node.executor.createActor({
        id: executionId(actor.id, generation), maxConcurrency: actor.request.options.maxConcurrency ?? 1,
        definition: actor.request.definition, args: actor.resolvedArgs!,
        context: {
          clusterId: this.id, sessionId: actor.sessionId, namespace: actor.namespace,
          nodeId: node.id, actorId: actor.id, attempt: actor.restarts + 1,
          ...(actor.request.options.placementGroupId ? { placementGroupId: actor.request.options.placementGroupId } : {}),
          ...(actor.request.options.captureChildTasks ? { captureChildTasks: true } : {}),
        },
      }));
      if (generation !== actor.generation || actor.state === "DEAD") return;
      if (result.ok) {
        actor.state = "ALIVE";
        this.scheduleCalls(actor);
      } else if (result.kind === "system") this.actorLost(actor, executionError(result));
      else this.endActor(actor, new ActorDiedError("Actor construction failed", { cause: fromWireError(result.error) }));
    } catch (error) {
      if (generation === actor.generation && actor.state !== "DEAD") this.actorLost(actor, error);
    }
  }

  private async runActorCall(actor: Actor, task: Job, node: ClusterNode, generation: number): Promise<void> {
    let failure: Error | undefined;
    let system = false;
    try {
      const result = await this.onNode(node, () => node.executor.callActor({
        id: task.id, actorId: executionId(actor.id, generation), method: task.method!, args: task.resolvedArgs!,
        context: {
          clusterId: this.id, sessionId: task.sessionId, namespace: this.sessions.get(task.sessionId) ?? actor.namespace,
          nodeId: node.id, actorId: actor.id, taskId: task.id, attempt: task.attempt,
          ...(actor.request.options.placementGroupId ? { placementGroupId: actor.request.options.placementGroupId } : {}),
          ...(actor.request.options.captureChildTasks ? { captureChildTasks: true } : {}),
        },
      }));
      if (result.ok) {
        if (task.state === "RUNNING") this.completeTask(task, result.value);
      } else {
        failure = executionError(result);
        system = result.kind === "system";
      }
    } catch (error) {
      failure = error instanceof Error ? error : new Error(String(error));
      system = true;
    } finally {
      if (system && generation === actor.generation && actor.state !== "DEAD") this.actorLost(actor, failure);
      if (failure && task.state === "RUNNING") {
        if (system && actor.state !== "DEAD" && this.canRetry(task.attempt, actor.request.options.maxTaskRetries ?? 0)) {
          task.state = "PENDING";
          if (actor.queueHead) actor.queue[--actor.queueHead] = task.id;
          else actor.queue.unshift(task.id);
        } else {
          this.failTask(task, system ? actor.deadError ?? new ActorDiedError("Actor call failed", { cause: failure }) : failure);
        }
      }
      actor.running.delete(task);
      this.scheduleCalls(actor);
    }
  }

  private releaseActor(actor: Actor): void {
    if (actor.node && actor.reservation && actor.node.alive) adjust(actor.ledger ?? actor.node.available, actor.reservation, 1);
    delete actor.reservation;
    delete actor.ledger;
    delete actor.node;
    delete actor.nodeId;
  }

  private actorLost(actor: Actor, error: unknown): void {
    if (actor.state === "DEAD") return;
    const node = actor.node;
    const execution = executionId(actor.id, actor.generation);
    ++actor.generation;
    this.releaseActor(actor);
    if (node?.alive) {
      actor.cleaning = true;
      void node.executor.killActor(execution).catch(() => {}).finally(() => {
        actor.cleaning = false;
        this.schedule();
      });
    }
    const max = actor.request.options.maxRestarts ?? 0;
    if (max === -1 || actor.restarts < max) {
      actor.restarts++;
      actor.state = "RESTARTING";
      this.pendingActors.add(actor);
    } else {
      this.endActor(actor, new ActorDiedError("Actor was lost", { cause: error }));
    }
    this.schedule();
  }

  private endActor(actor: Actor, error: Error): void {
    if (actor.state === "DEAD") return;
    ++actor.generation;
    actor.state = "DEAD";
    this.pendingActors.delete(actor);
    delete actor.resolvedArgs;
    actor.deadError = error;
    actor.controller.abort();
    this.releaseActor(actor);
    if (actor.name) {
      const key = nameKey(actor.namespace, actor.name);
      if (this.names.get(key) === actor.id) this.names.delete(key);
    }
    for (let i = actor.queueHead; i < actor.queue.length; i++) {
      const task = this.tasks.get(actor.queue[i]!);
      if (task) this.failTask(task, error);
    }
    actor.queue.length = 0;
    actor.queueHead = 0;
    for (const task of actor.running) this.failTask(task, error);
    this.schedule();
  }

  private async killActor(actor: Actor): Promise<void> {
    const node = actor.node;
    const execution = executionId(actor.id, actor.generation);
    this.endActor(actor, new ActorDiedError("Actor was stopped"));
    if (node?.alive) await node.executor.killActor(execution).catch(() => {});
  }

  private state(): ClusterState {
    const nodes: NodeState[] = [...this.nodes.values()].map((node) => ({
      id: node.id, alive: node.alive, resources: { ...node.resources }, available: { ...node.available },
      modules: [...node.modules], ...(node.address ? { address: node.address } : {}),
    }));
    const tasks = this.history.list();
    const actors: ActorState[] = [...this.actors.values()].map((actor) => ({
      id: actor.id, state: actor.state, namespace: actor.namespace, restarts: actor.restarts,
      ...(actor.name ? { name: actor.name } : {}), ...(actor.nodeId ? { nodeId: actor.nodeId } : {}),
    }));
    const placementGroups: PlacementGroupState[] = [...this.groups.values()].map((group) => ({
      id: group.id, state: group.state, strategy: group.strategy, namespace: group.namespace,
      bundles: group.bundles.map((bundle) => ({ ...bundle })),
      nodeIds: group.assignments.map((assignment) => assignment?.node.id ?? null),
      ...(group.name ? { name: group.name } : {}),
    }));
    return { clusterId: this.id, nodes, tasks, actors, placementGroups, objects: this.store.stats() };
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    clearInterval(this.timer);
    await Promise.all([...this.tasks.values()].map((task) => this.cancelTask(task)));
    await Promise.all([...this.actors.values()].map((actor) => this.killActor(actor)));
    await Promise.all([...this.groups.values()].map((group) => this.removeGroup(group)));
    for (const node of this.nodes.values()) node.controller.abort();
    this.store.close();
  }
}
