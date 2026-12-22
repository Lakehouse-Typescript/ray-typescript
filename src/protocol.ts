import type { WireError } from "./errors.js";

export type Resources = Record<string, number>;

export interface WorkDefinition {
  module: string;
  exportName: string;
}

export interface ResourceOptions {
  numCpus?: number;
  numGpus?: number;
  resources?: Resources;
  nodeId?: string;
  softNodeAffinity?: boolean;
  placementGroupId?: string;
  bundleIndex?: number;
  captureChildTasks?: boolean;
}

export interface TaskOptions extends ResourceOptions {
  maxRetries?: number;
  retryExceptions?: boolean;
}

export interface ActorOptions extends ResourceOptions {
  name?: string;
  namespace?: string;
  lifetime?: "owned" | "detached";
  maxRestarts?: number;
  maxTaskRetries?: number;
  maxConcurrency?: number;
}

export type WireArgument = { value: string } | { ref: string };

export interface RuntimeContext {
  clusterId: string;
  sessionId: string;
  namespace: string;
  nodeId: string;
  taskId?: string;
  actorId?: string;
  placementGroupId?: string;
  captureChildTasks?: boolean;
  attempt: number;
}

export interface TaskInvocation {
  id: string;
  definition: WorkDefinition;
  args: string[];
  context: RuntimeContext;
}

export interface ActorCreation {
  id: string;
  maxConcurrency: number;
  definition: WorkDefinition;
  args: string[];
  context: RuntimeContext;
}

export interface ActorInvocation {
  id: string;
  actorId: string;
  method: string;
  args: string[];
  context: RuntimeContext;
}

export type ExecutionResult =
  | { ok: true; value: string }
  | { ok: false; kind: "application" | "system"; error: WireError };

export interface NodeRegistration {
  id: string;
  session: string;
  address: string;
  resources: Resources;
  modules: string[];
}

export interface TaskSubmission {
  id: string;
  sessionId: string;
  definition: WorkDefinition;
  args: WireArgument[];
  options: TaskOptions;
}

export interface ActorSubmission {
  id: string;
  sessionId: string;
  definition: WorkDefinition;
  args: WireArgument[];
  options: ActorOptions;
}

export interface ActorCall {
  id: string;
  sessionId: string;
  actorId: string;
  method: string;
  args: WireArgument[];
}

export interface NodeState {
  id: string;
  address?: string;
  alive: boolean;
  resources: Resources;
  available: Resources;
  modules: string[];
}

export interface TaskState {
  id: string;
  state: "PENDING" | "WAITING_FOR_ARGS" | "RUNNING" | "SUCCEEDED" | "FAILED" | "CANCELLED";
  nodeId?: string;
  attempt: number;
  actorId?: string;
}

export interface ActorState {
  id: string;
  state: "PENDING" | "CREATING" | "ALIVE" | "RESTARTING" | "DEAD";
  nodeId?: string;
  name?: string;
  namespace: string;
  restarts: number;
}

export type PlacementStrategy = "PACK" | "SPREAD" | "STRICT_PACK" | "STRICT_SPREAD";

export interface PlacementGroupOptions {
  strategy?: PlacementStrategy;
  name?: string;
  namespace?: string;
  lifetime?: "owned" | "detached";
}

export interface PlacementGroupState {
  id: string;
  state: "PENDING" | "CREATED" | "RESCHEDULING" | "REMOVED";
  strategy: PlacementStrategy;
  bundles: Resources[];
  nodeIds: (string | null)[];
  name?: string;
  namespace: string;
}

export interface PlacementGroupRequest {
  id: string;
  sessionId: string;
  bundles: Resources[];
  options: PlacementGroupOptions;
}

export interface ClusterState {
  clusterId: string;
  nodes: NodeState[];
  tasks: TaskState[];
  actors: ActorState[];
  placementGroups: PlacementGroupState[];
  objects: { pending: number; ready: number; failed: number; memoryBytes: number; spilledBytes: number };
}

export interface RpcMethods {
  "session.open": { params: { id: string; namespace: string }; result: { clusterId: string } };
  "session.close": { params: { id: string }; result: null };
  "task.submit": { params: TaskSubmission; result: null };
  "task.cancel": { params: { id: string }; result: null };
  "task.sleep": { params: { callerTaskId: string; durationMs: number }; result: null };
  "object.put": { params: { id: string; value: string }; result: null };
  "object.get": { params: { id: string; timeoutMs?: number; callerTaskId?: string }; result: string };
  "object.getMany": { params: { ids: string[]; timeoutMs?: number; callerTaskId?: string }; result: string[] };
  "object.wait": { params: { ids: string[]; numReturns: number; timeoutMs?: number; callerTaskId?: string }; result: { ready: string[]; remaining: string[] } };
  "actor.create": { params: ActorSubmission; result: null };
  "actor.call": { params: ActorCall; result: null };
  "actor.lookup": { params: { name: string; namespace: string }; result: string };
  "actor.kill": { params: { id: string }; result: null };
  "placement.create": { params: PlacementGroupRequest; result: null };
  "placement.ready": { params: { id: string; timeoutMs?: number }; result: null };
  "placement.remove": { params: { id: string }; result: null };
  "placement.lookup": { params: { name: string; namespace: string }; result: string };
  "cluster.state": { params: Record<string, never>; result: ClusterState };
  "node.register": { params: NodeRegistration; result: { heartbeatIntervalMs: number } };
  "node.heartbeat": { params: { id: string; session: string }; result: null };
  "node.unregister": { params: { id: string; session: string }; result: null };
  "execute.task": { params: TaskInvocation; result: ExecutionResult };
  "execute.cancel": { params: { id: string }; result: null };
  "execute.actor.create": { params: ActorCreation; result: ExecutionResult };
  "execute.actor.call": { params: ActorInvocation; result: ExecutionResult };
  "execute.actor.kill": { params: { id: string }; result: null };
}

export type RpcMethod = keyof RpcMethods;
export type RpcParams<M extends RpcMethod> = RpcMethods[M]["params"];
export type RpcResult<M extends RpcMethod> = RpcMethods[M]["result"];
export type RpcDispatch = <M extends RpcMethod>(method: M, params: RpcParams<M>) => Promise<RpcResult<M>>;
