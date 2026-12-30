import { randomUUID } from "node:crypto";
import { setTimeout as delay } from "node:timers/promises";
import { decode, prepareValue } from "./codec.js";
import { getRuntimeContext, getWorkerConnection } from "./context.js";
import { ObjectRef } from "./object-ref.js";
import { InvalidArgumentError, UnavailableError } from "./errors.js";
import { validateTimeout } from "./runtime/object-store.js";
import { validateActorOptions, validateTaskOptions } from "./runtime/resources.js";
import { validatePlacement } from "./placement.js";
import { remoteDispatch } from "./rpc.js";
import type {
  ActorOptions, ClusterState, PlacementGroupOptions, Resources, ResourceOptions, RpcDispatch, TaskOptions, WireArgument, WorkDefinition,
} from "./protocol.js";

type AnyFunction = (...args: any[]) => any;
type AnyConstructor = new (...args: any[]) => object;
type RemoteArgs<A extends readonly unknown[]> = { [K in keyof A]: A[K] | ObjectRef<A[K]> };
type MethodKeys<T> = { [K in keyof T]-?: T[K] extends AnyFunction ? K : never }[keyof T] & string;
type Method<T, K extends MethodKeys<T>> = Extract<T[K], AnyFunction>;
type Accepted = Promise<void>;

function observe(promise: Promise<void>): Promise<void> {
  void promise.catch(() => {});
  return promise;
}

// The local transport passes objects by reference. Freeze the placement
// request at submission so later edits cannot change a queued job's needs.
function snapshotOptions<T extends ResourceOptions>(options: T): T {
  return options.resources ? { ...options, resources: { ...options.resources } } : { ...options };
}

export class RemoteTask<F extends AnyFunction> {
  constructor(
    private readonly runtime: RayRuntime,
    private readonly definition: WorkDefinition,
    private readonly options: TaskOptions,
  ) {}
  remote(...args: RemoteArgs<Parameters<F>>): ObjectRef<Awaited<ReturnType<F>>> {
    return this.runtime.submitTask(this.definition, this.options, args);
  }
  withOptions(options: TaskOptions): RemoteTask<F> {
    return this.runtime.task<F>(this.definition.module, this.definition.exportName, { ...this.options, ...options });
  }
}

export class RemoteMethod<F extends AnyFunction> {
  constructor(private readonly invoke: (...args: RemoteArgs<Parameters<F>>) => ObjectRef<Awaited<ReturnType<F>>>) {}
  remote(...args: RemoteArgs<Parameters<F>>): ObjectRef<Awaited<ReturnType<F>>> { return this.invoke(...args); }
}

export class ActorHandleBase<T extends object> {
  constructor(
    private readonly runtime: RayRuntime,
    readonly $id: string,
    private readonly accepted: Accepted = Promise.resolve(),
  ) {}
  $call<K extends MethodKeys<T>>(method: K, ...args: RemoteArgs<Parameters<Method<T, K>>>): ObjectRef<Awaited<ReturnType<Method<T, K>>>> {
    return this.runtime.submitActorCall(this.$id, this.accepted, method, args);
  }
  async $kill(): Promise<void> {
    await this.accepted;
    await this.runtime.killActor(this.$id);
  }
}

export type ActorHandle<T extends object> = ActorHandleBase<T> & {
  [K in MethodKeys<T>]: RemoteMethod<Method<T, K>>;
};

function actorProxy<T extends object>(handle: ActorHandleBase<T>): ActorHandle<T> {
  return new Proxy(handle, {
    get(target, property, receiver) {
      if (property === "then") return undefined;
      if (typeof property !== "string" || Reflect.has(target, property)) return Reflect.get(target, property, receiver) as unknown;
      return new RemoteMethod((...args: unknown[]) => target.$call(property as MethodKeys<T>, ...args as Parameters<Method<T, MethodKeys<T>>>));
    },
  }) as ActorHandle<T>;
}

export class RemoteActor<C extends AnyConstructor> {
  constructor(
    private readonly runtime: RayRuntime,
    private readonly definition: WorkDefinition,
    private readonly options: ActorOptions,
  ) {}
  remote(...args: RemoteArgs<ConstructorParameters<C>>): ActorHandle<InstanceType<C>> {
    return this.runtime.createActor<InstanceType<C>>(this.definition, this.options, args);
  }
  withOptions(options: ActorOptions): RemoteActor<C> {
    return this.runtime.actor<C>(this.definition.module, this.definition.exportName, { ...this.options, ...options });
  }
}

export interface ConnectOptions {
  namespace?: string;
}

export interface WaitOptions {
  numReturns?: number;
  timeoutMs?: number;
}

export class PlacementGroup {
  constructor(
    private readonly runtime: RayRuntime,
    readonly id: string,
    private readonly accepted: Accepted = Promise.resolve(),
  ) {}

  options(bundleIndex = -1): ResourceOptions {
    if (!Number.isSafeInteger(bundleIndex) || bundleIndex < -1) {
      throw new InvalidArgumentError("bundleIndex must be -1 or a nonnegative integer");
    }
    return { placementGroupId: this.id, bundleIndex };
  }

  async ready(options: { timeoutMs?: number } = {}): Promise<this> {
    validateTimeout(options.timeoutMs);
    await this.accepted;
    await this.runtime.waitForPlacement(this.id, options.timeoutMs);
    return this;
  }

  async remove(): Promise<void> {
    await this.accepted;
    await this.runtime.removePlacement(this.id);
  }
}

export class RayRuntime {
  private writes: Promise<void> = Promise.resolve();
  private closed = false;
  private closing: Promise<void> | undefined;
  private shutdown: (() => Promise<void>) | undefined;

  private constructor(
    private readonly dispatch: RpcDispatch,
    readonly sessionId: string,
    readonly clusterId: string,
    readonly namespace: string,
    private readonly ownsSession: boolean,
    private readonly callerTaskId?: string,
    private readonly inheritedPlacement?: string,
  ) {}

  /** @internal */
  static async open(dispatch: RpcDispatch, namespace = "default"): Promise<RayRuntime> {
    if (!namespace.trim()) throw new InvalidArgumentError("Namespace must be nonempty");
    const sessionId = randomUUID();
    const { clusterId } = await dispatch("session.open", { id: sessionId, namespace });
    return new RayRuntime(dispatch, sessionId, clusterId, namespace, true);
  }

  static async connect(address: string, token: string, options: ConnectOptions = {}): Promise<RayRuntime> {
    return RayRuntime.open(remoteDispatch(address, token), options.namespace);
  }

  /** @internal */
  static attach(address: string, token: string, sessionId: string, namespace: string, clusterId: string, taskId?: string, placement?: string): RayRuntime {
    return new RayRuntime(remoteDispatch(address, token), sessionId, clusterId, namespace, false, taskId, placement);
  }

  /** @internal */
  async flushWrites(): Promise<void> { await this.writes; }

  /** @internal */
  isClosed(): boolean { return this.closed; }

  /** @internal */
  setShutdown(shutdown: () => Promise<void>): void { this.shutdown = shutdown; }

  private enqueue(operation: () => Promise<unknown>): Accepted {
    if (this.closed) throw new UnavailableError("Runtime is closed");
    const next = this.writes.then(operation).then(() => {});
    this.writes = next.catch(() => {});
    return observe(next);
  }

  private arguments(args: readonly unknown[]): { values: WireArgument[]; accepted: Promise<void[]> } {
    const pending: Promise<void>[] = [];
    const values = args.map((arg): WireArgument => {
      if (arg instanceof ObjectRef) {
        if (arg.clusterId !== this.clusterId) throw new InvalidArgumentError("Object reference belongs to another cluster");
        pending.push(arg.whenAccepted());
        return { ref: arg.id };
      }
      const encoded = prepareValue(arg, this.clusterId);
      pending.push(encoded.accepted.then(() => {}));
      return { value: encoded.data };
    });
    const accepted = Promise.all(pending);
    void accepted.catch(() => {});
    return { values, accepted };
  }

  private inheritPlacement<T extends ResourceOptions>(options: T): T {
    if (!this.inheritedPlacement || options.nodeId || options.placementGroupId || options.captureChildTasks === false) return options;
    return { ...options, placementGroupId: this.inheritedPlacement, captureChildTasks: true };
  }

  /** Bind a map of worker modules once and infer each task from its exported function. */
  tasks<Modules extends object>() {
    return <Name extends keyof Modules & string, Key extends MethodKeys<Modules[Name]>>(
      module: Name, exportName: Key, options: TaskOptions = {},
    ): RemoteTask<Method<Modules[Name], Key>> =>
      this.task<Method<Modules[Name], Key>>(module, exportName, options);
  }

  task<F extends AnyFunction = AnyFunction>(module: string, exportName: string, options: TaskOptions = {}): RemoteTask<F> {
    options = this.inheritPlacement(options);
    validateTaskOptions(options);
    return new RemoteTask(this, { module, exportName }, options);
  }

  actor<C extends AnyConstructor = AnyConstructor>(module: string, exportName: string, options: ActorOptions = {}): RemoteActor<C> {
    options = this.inheritPlacement(options);
    validateActorOptions(options);
    return new RemoteActor(this, { module, exportName }, options);
  }

  /** @internal */
  submitTask<R>(definition: WorkDefinition, options: TaskOptions, args: readonly unknown[]): ObjectRef<R> {
    const id = randomUUID();
    options = snapshotOptions(options);
    const encoded = this.arguments(args);
    const accepted = this.enqueue(async () => {
      await encoded.accepted;
      await this.dispatch("task.submit", { id, sessionId: this.sessionId, definition, options, args: encoded.values });
    });
    return new ObjectRef(id, this.clusterId, accepted);
  }

  /** @internal */
  createActor<T extends object>(definition: WorkDefinition, options: ActorOptions, args: readonly unknown[]): ActorHandle<T> {
    const id = randomUUID();
    options = snapshotOptions(options);
    const encoded = this.arguments(args);
    const accepted = this.enqueue(async () => {
      await encoded.accepted;
      await this.dispatch("actor.create", { id, sessionId: this.sessionId, definition, options, args: encoded.values });
    });
    return actorProxy(new ActorHandleBase<T>(this, id, accepted));
  }

  /** @internal */
  submitActorCall<R>(actorId: string, actorAccepted: Accepted, method: string, args: readonly unknown[]): ObjectRef<R> {
    const id = randomUUID();
    const encoded = this.arguments(args);
    const accepted = this.enqueue(async () => {
      await Promise.all([actorAccepted, encoded.accepted]);
      await this.dispatch("actor.call", { id, sessionId: this.sessionId, actorId, method, args: encoded.values });
    });
    return new ObjectRef(id, this.clusterId, accepted);
  }

  put<T>(value: T): ObjectRef<T> {
    const id = randomUUID();
    const encoded = prepareValue(value, this.clusterId);
    const accepted = this.enqueue(async () => {
      await encoded.accepted;
      await this.dispatch("object.put", { id, value: encoded.data });
    });
    return new ObjectRef(id, this.clusterId, accepted);
  }

  ref<T = unknown>(id: string): ObjectRef<T> { return new ObjectRef<T>(id, this.clusterId); }

  private checkRef(ref: ObjectRef<unknown>): void {
    if (!(ref instanceof ObjectRef) || ref.clusterId !== this.clusterId) {
      throw new InvalidArgumentError("Expected an object reference from this cluster");
    }
  }

  async get<T>(ref: ObjectRef<T>, options?: { timeoutMs?: number }): Promise<T>;
  async get<T extends readonly ObjectRef<unknown>[]>(refs: T, options?: { timeoutMs?: number }): Promise<{ [K in keyof T]: T[K] extends ObjectRef<infer V> ? V : never }>;
  async get(ref: ObjectRef<unknown> | readonly ObjectRef<unknown>[], options: { timeoutMs?: number } = {}): Promise<unknown> {
    validateTimeout(options.timeoutMs);
    const caller = this.callerTaskId ? { callerTaskId: this.callerTaskId } : {};
    const timeout = options.timeoutMs !== undefined ? { timeoutMs: options.timeoutMs } : {};
    if (Array.isArray(ref)) {
      for (const item of ref) this.checkRef(item);
      await Promise.all(ref.map((item) => item.whenAccepted()));
      const values = await this.dispatch("object.getMany", { ids: ref.map((item) => item.id), ...timeout, ...caller });
      return values.map((value) => decode(value));
    }
    const item = ref as ObjectRef<unknown>;
    this.checkRef(item);
    await item.whenAccepted();
    return decode(await this.dispatch("object.get", { id: item.id, ...timeout, ...caller }));
  }

  async wait<T>(refs: readonly ObjectRef<T>[], options: WaitOptions = {}): Promise<{ ready: ObjectRef<T>[]; remaining: ObjectRef<T>[] }> {
    validateTimeout(options.timeoutMs);
    for (const ref of refs) this.checkRef(ref);
    await Promise.all(refs.map((ref) => ref.whenAccepted()));
    const result = await this.dispatch("object.wait", {
      ids: refs.map((ref) => ref.id), numReturns: options.numReturns ?? (refs.length ? 1 : 0),
      ...(options.timeoutMs !== undefined ? { timeoutMs: options.timeoutMs } : {}),
      ...(this.callerTaskId ? { callerTaskId: this.callerTaskId } : {}),
    });
    const byId = new Map(refs.map((ref) => [ref.id, ref]));
    return {
      ready: result.ready.map((id) => byId.get(id)!),
      remaining: result.remaining.map((id) => byId.get(id)!),
    };
  }

  createPlacementGroup(bundles: Resources[], options: PlacementGroupOptions = {}): PlacementGroup {
    validatePlacement(bundles, options);
    const id = randomUUID();
    const copy = bundles.map((bundle) => ({ ...bundle }));
    const accepted = this.enqueue(() => this.dispatch("placement.create", {
      id, sessionId: this.sessionId, bundles: copy, options: { ...options },
    }));
    return new PlacementGroup(this, id, accepted);
  }

  async getPlacementGroup(name: string, namespace = this.namespace): Promise<PlacementGroup> {
    const id = await this.dispatch("placement.lookup", { name, namespace });
    return new PlacementGroup(this, id);
  }

  /** @internal */
  async waitForPlacement(id: string, timeoutMs?: number): Promise<void> {
    await this.dispatch("placement.ready", { id, ...(timeoutMs !== undefined ? { timeoutMs } : {}) });
  }

  /** @internal */
  async removePlacement(id: string): Promise<void> { await this.dispatch("placement.remove", { id }); }

  async sleep(durationMs: number): Promise<void> {
    if (!Number.isSafeInteger(durationMs) || durationMs < 0 || durationMs > 2_147_483_647) {
      throw new InvalidArgumentError("durationMs must be a nonnegative 32-bit integer");
    }
    if (this.callerTaskId) await this.dispatch("task.sleep", { callerTaskId: this.callerTaskId, durationMs });
    else await delay(durationMs);
  }

  async cancel(ref: ObjectRef<unknown>): Promise<void> {
    this.checkRef(ref);
    await ref.whenAccepted();
    await this.dispatch("task.cancel", { id: ref.id });
  }

  async getActor<T extends object>(name: string, namespace = this.namespace): Promise<ActorHandle<T>> {
    const id = await this.dispatch("actor.lookup", { name, namespace });
    return actorProxy(new ActorHandleBase<T>(this, id));
  }

  /** @internal */
  async killActor(id: string): Promise<void> { await this.dispatch("actor.kill", { id }); }

  async state(): Promise<ClusterState> { return this.dispatch("cluster.state", {}); }

  /** Calls `close()` at the end of an `await using` scope. */
  [Symbol.asyncDispose](): Promise<void> {
    return this.close();
  }

  async close(): Promise<void> {
    if (this.closing) return this.closing;
    this.closed = true;
    this.closing = (async () => {
      try {
        await this.writes;
        if (this.ownsSession) await this.dispatch("session.close", { id: this.sessionId });
      } finally { await this.shutdown?.(); }
    })();
    return this.closing;
  }
}

const workerRuntimes = new Map<string, RayRuntime>();

function workerRuntimeKey(): string | undefined {
  const context = getRuntimeContext();
  return context?.taskId ?? context?.actorId;
}

export function getRuntime(): RayRuntime {
  const context = getRuntimeContext();
  const connection = getWorkerConnection();
  const key = workerRuntimeKey();
  if (!context || !connection || !key) throw new UnavailableError("No worker runtime is available");
  let runtime = workerRuntimes.get(key);
  if (!runtime || runtime.isClosed()) {
    runtime = RayRuntime.attach(connection.address, connection.token, context.sessionId,
      context.namespace, context.clusterId, context.taskId,
      context.captureChildTasks ? context.placementGroupId : undefined);
    workerRuntimes.set(key, runtime);
  }
  return runtime;
}

export async function flushWorkerRuntime(): Promise<void> {
  const key = workerRuntimeKey();
  if (!key) return;
  await workerRuntimes.get(key)?.flushWrites();
  workerRuntimes.delete(key);
}
