import { randomBytes, randomUUID } from "node:crypto";
import { Coordinator } from "./coordinator.js";
import { RayRuntime } from "./client.js";
import { ExecutionNode } from "./runtime/execution-node.js";
import type { ModuleMap } from "./runtime/execution-node.js";
import { InvalidArgumentError, NodeLostError } from "./errors.js";
import { nodeResources } from "./runtime/resources.js";
import { checkListenToken, isLoopback, normalizeAddress, remoteDispatch, RpcServer } from "./rpc.js";
import type { ResourceOptions, RpcDispatch, RpcMethod, RpcParams, RpcResult } from "./protocol.js";

export interface NodeOptions extends ResourceOptions {
  modules?: ModuleMap;
  nodeId?: string;
}

export interface HeadOptions extends NodeOptions {
  host?: string;
  port?: number;
  advertiseHost?: string;
  token?: string;
  namespace?: string;
  includeLocalNode?: boolean;
  maxObjectMemoryBytes?: number;
  /** Completed task and actor-call records to keep in state(). Defaults to all. */
  maxTaskHistory?: number;
  nodeTimeoutMs?: number;
}

export interface RayHead {
  readonly runtime: RayRuntime;
  readonly address: string;
  readonly token: string;
  close(): Promise<void>;
}

export interface WorkerOptions extends NodeOptions {
  headAddress: string;
  token: string;
  host?: string;
  port?: number;
  advertiseHost?: string;
  heartbeatIntervalMs?: number;
}

export interface RayWorker {
  readonly id: string;
  readonly address: string;
  close(): Promise<void>;
}

function listenOptions(host: string, token: string | undefined, advertiseHost: string | undefined): void {
  checkListenToken(host, token);
  if ((host === "0.0.0.0" || host === "::") && (!advertiseHost || isLoopback(advertiseHost))) {
    throw new InvalidArgumentError("Wildcard listeners require a reachable advertiseHost");
  }
}

export async function startHead(options: HeadOptions = {}): Promise<RayHead> {
  return openHead(options, false);
}

async function openHead(options: HeadOptions, localOnly: boolean): Promise<RayHead> {
  const host = options.host ?? "127.0.0.1";
  listenOptions(host, options.token, options.advertiseHost);
  const token = options.token ?? randomBytes(32).toString("base64url");
  if (!token) throw new InvalidArgumentError("Token must be nonempty");
  const coordinator = new Coordinator({
    localOnly,
    token,
    ...(options.maxObjectMemoryBytes !== undefined ? { maxObjectMemoryBytes: options.maxObjectMemoryBytes } : {}),
    ...(options.maxTaskHistory !== undefined ? { maxTaskHistory: options.maxTaskHistory } : {}),
    ...(options.nodeTimeoutMs !== undefined ? { nodeTimeoutMs: options.nodeTimeoutMs } : {}),
  });
  const local = options.includeLocalNode === false ? undefined : new ExecutionNode(options.modules);
  const server = new RpcServer(token, coordinator.dispatch);
  let address: string;
  try {
    address = await server.listen(host, options.port ?? 0, options.advertiseHost);
    if (local) {
      local.setConnection({ address, token });
      coordinator.addLocalNode(options.nodeId ?? randomUUID(), local, nodeResources(options), Object.keys(local.modules));
    }
    const runtime = await RayRuntime.open(coordinator.dispatch, options.namespace);
    runtime.setShutdown(async () => {
      await coordinator.close();
      await local?.close();
      await server.close();
    });
    return { runtime, address, token, close: () => runtime.close() };
  } catch (error) {
    await coordinator.close();
    await local?.close();
    await server.close();
    throw error;
  }
}

export async function init(options: HeadOptions = {}): Promise<RayRuntime> {
  // With no shared token, init returns only the local runtime. A published
  // head can still accept workers advertising new modules after submission.
  const localOnly = options.token === undefined && options.includeLocalNode !== false;
  return (await openHead(options, localOnly)).runtime;
}

export async function startWorker(options: WorkerOptions): Promise<RayWorker> {
  const host = options.host ?? "127.0.0.1";
  listenOptions(host, options.token, options.advertiseHost);
  if (!options.token) throw new InvalidArgumentError("Token must be nonempty");
  if (options.heartbeatIntervalMs !== undefined &&
      (!Number.isSafeInteger(options.heartbeatIntervalMs) || options.heartbeatIntervalMs < 250)) {
    throw new InvalidArgumentError("heartbeatIntervalMs must be at least 250");
  }
  const head = remoteDispatch(normalizeAddress(options.headAddress), options.token);
  const id = options.nodeId ?? randomUUID();
  const session = randomUUID();
  const resources = nodeResources(options);
  const connection = { address: normalizeAddress(options.headAddress), token: options.token };
  let node = new ExecutionNode(options.modules, connection);
  const dispatch: RpcDispatch = async <M extends RpcMethod>(method: M, params: RpcParams<M>): Promise<RpcResult<M>> => {
    switch (method) {
      case "execute.task": return await node.task(params as RpcParams<"execute.task">) as RpcResult<M>;
      case "execute.cancel": await node.cancel((params as RpcParams<"execute.cancel">).id); break;
      case "execute.actor.create": return await node.createActor(params as RpcParams<"execute.actor.create">) as RpcResult<M>;
      case "execute.actor.call": return await node.callActor(params as RpcParams<"execute.actor.call">) as RpcResult<M>;
      case "execute.actor.kill": await node.killActor((params as RpcParams<"execute.actor.kill">).id); break;
      default: throw new InvalidArgumentError("Unsupported worker RPC");
    }
    return null as RpcResult<M>;
  };
  const server = new RpcServer(options.token, dispatch);
  let address: string;
  let timer: NodeJS.Timeout | undefined;
  let closed = false;
  let busy = false;
  try {
    address = await server.listen(host, options.port ?? 0, options.advertiseHost);
    const register = async (): Promise<number> => {
      const result = await head("node.register", { id, session, address, resources, modules: Object.keys(node.modules) });
      return result.heartbeatIntervalMs;
    };
    const suggestedInterval = await register();
    const interval = Math.min(options.heartbeatIntervalMs ?? suggestedInterval, suggestedInterval);
    timer = setInterval(() => {
      if (busy || closed) return;
      busy = true;
      void (async () => {
        try { await head("node.heartbeat", { id, session }); }
        catch (error) {
          if (error instanceof NodeLostError && !closed) {
            await node.close();
            node = new ExecutionNode(options.modules, connection);
            await register().catch(() => {});
          }
        } finally { busy = false; }
      })();
    }, interval);
    timer.unref();
    return {
      id, address,
      async close(): Promise<void> {
        if (closed) return;
        closed = true;
        if (timer) clearInterval(timer);
        await head("node.unregister", { id, session }).catch(() => {});
        await node.close();
        await server.close();
      },
    };
  } catch (error) {
    if (timer) clearInterval(timer);
    await node.close();
    await server.close();
    throw error;
  }
}
