import { createServer } from "node:http";
import type { IncomingMessage, Server, ServerResponse } from "node:http";
import type { AddressInfo } from "node:net";
import type { ActorHandle, RayRuntime } from "./client.js";
import type { ObjectRef } from "./object-ref.js";
import type { ActorOptions } from "./protocol.js";
import type { ServeReplica } from "./workers/serve-replica.js";
import { InvalidArgumentError, UnavailableError } from "./errors.js";
import { checkListenToken } from "./rpc.js";

export interface DeploymentOptions {
  module: string;
  exportName: string;
  kind?: "function" | "class";
  initArgs?: unknown[];
  replicas?: number;
  startupTimeoutMs?: number;
  routePrefix?: string;
  actorOptions?: Omit<ActorOptions, "name" | "namespace" | "lifetime">;
}

export interface ServeRequest {
  method: string;
  url: string;
  headers: Record<string, string | string[] | undefined>;
  body: Buffer;
}

export interface ServeResponse {
  readonly rayServeResponse: true;
  status: number;
  headers: Record<string, string>;
  body: unknown;
}

export function response(body: unknown, status = 200, headers: Record<string, string> = {}): ServeResponse {
  return { rayServeResponse: true, status, headers, body };
}

interface Deployment {
  options: DeploymentOptions;
  replicas: ActorHandle<ServeReplica>[];
  next: number;
}

function replicaCount(count: number): void {
  if (!Number.isSafeInteger(count) || count < 1) throw new InvalidArgumentError("replicas must be a positive integer");
}

function route(prefix: string): string {
  if (!prefix.startsWith("/") || (prefix.length > 1 && prefix.endsWith("/")) || prefix.includes("?") || prefix.includes("#")) {
    throw new InvalidArgumentError("routePrefix must be an absolute path without a trailing slash");
  }
  return prefix;
}

export class DeploymentHandle {
  constructor(private readonly deployment: Deployment) {}

  remote(...args: unknown[]): ObjectRef<unknown> { return this.method(null, ...args); }

  method(name: string | null, ...args: unknown[]): ObjectRef<unknown> {
    const { replicas } = this.deployment;
    if (!replicas.length) throw new UnavailableError("Deployment has no replicas");
    const actor = replicas[this.deployment.next++ % replicas.length]!;
    return actor.invoke.remote(name, ...args);
  }
}

export class Serve {
  private readonly deployments = new Map<string, Deployment>();
  private server: Server | undefined;
  private closed = false;

  constructor(private readonly ray: RayRuntime) {}

  async deploy(name: string, options: DeploymentOptions): Promise<DeploymentHandle> {
    if (this.closed) throw new UnavailableError("Serve is closed");
    if (!name || this.deployments.has(name)) throw new InvalidArgumentError("Deployment name must be unique");
    const prefix = route(options.routePrefix ?? `/${name}`);
    if ([...this.deployments.values()].some((deployment) => deployment.options.routePrefix === prefix)) {
      throw new InvalidArgumentError("Route prefix is already in use");
    }
    const count = options.replicas ?? 1;
    replicaCount(count);
    const deployment: Deployment = { options: { ...options, routePrefix: prefix }, replicas: [], next: 0 };
    this.deployments.set(name, deployment);
    try { await this.addReplicas(deployment, count); }
    catch (error) { this.deployments.delete(name); throw error; }
    return new DeploymentHandle(deployment);
  }

  private async addReplicas(deployment: Deployment, count: number): Promise<void> {
    const { module, exportName, kind = "class", initArgs = [], actorOptions = {} } = deployment.options;
    const actors = Array.from({ length: count }, () =>
      this.ray.actor<typeof ServeReplica>("__ray_serve", "ServeReplica", {
        numCpus: 1, maxConcurrency: 5, maxRestarts: 2, maxTaskRetries: 1, ...actorOptions,
      }).remote({ module, exportName }, kind, initArgs));
    try {
      await this.ray.get(actors.map((actor) => actor.initialized.remote()), { timeoutMs: deployment.options.startupTimeoutMs ?? 30_000 });
      deployment.replicas.push(...actors);
    } catch (error) {
      await Promise.allSettled(actors.map((actor) => actor.$kill()));
      throw error;
    }
  }

  async scale(name: string, count: number): Promise<void> {
    replicaCount(count);
    const deployment = this.deployments.get(name);
    if (!deployment) throw new InvalidArgumentError("Deployment was not found");
    const difference = count - deployment.replicas.length;
    if (difference > 0) await this.addReplicas(deployment, difference);
    else if (difference < 0) await Promise.all(deployment.replicas.splice(count).map((actor) => actor.$kill()));
  }

  async remove(name: string): Promise<void> {
    const deployment = this.deployments.get(name);
    if (!deployment) return;
    this.deployments.delete(name);
    await Promise.all(deployment.replicas.splice(0).map((actor) => actor.$kill()));
  }

  async listen(options: { host?: string; port?: number; allowExternal?: boolean } = {}): Promise<string> {
    if (this.closed || this.server) throw new UnavailableError("Serve is closed or already listening");
    const host = options.host ?? "127.0.0.1";
    if (!options.allowExternal) checkListenToken(host);
    const server = createServer((request, result) => { void this.handle(request, result); });
    await new Promise<void>((resolve, reject) => {
      server.once("error", reject);
      server.listen(options.port ?? 0, host, () => { server.off("error", reject); resolve(); });
    });
    this.server = server;
    const address = server.address() as AddressInfo;
    const visibleHost = host.includes(":") ? `[${host}]` : host;
    return `http://${visibleHost}:${address.port}`;
  }

  private async handle(request: IncomingMessage, result: ServerResponse): Promise<void> {
    try {
      const path = new URL(request.url ?? "/", "http://localhost").pathname;
      const matches = [...this.deployments.values()].filter(({ options }) => {
        const prefix = options.routePrefix!;
        return prefix === "/" || path === prefix || path.startsWith(`${prefix}/`);
      }).sort((a, b) => b.options.routePrefix!.length - a.options.routePrefix!.length);
      if (!matches[0]) { result.writeHead(404).end(); return; }
      const chunks: Buffer[] = [];
      let size = 0;
      for await (const chunk of request) {
        const bytes = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
        size += bytes.length;
        if (size > 4 * 1024 * 1024) { result.writeHead(413).end(); return; }
        chunks.push(bytes);
      }
      const input: ServeRequest = {
        method: request.method ?? "GET", url: request.url ?? "/", headers: { ...request.headers }, body: Buffer.concat(chunks),
      };
      const value = await this.ray.get(new DeploymentHandle(matches[0]).remote(input));
      const wrapped = value && typeof value === "object" && (value as Partial<ServeResponse>).rayServeResponse === true
        ? value as ServeResponse : response(value);
      if (!Number.isInteger(wrapped.status) || wrapped.status < 100 || wrapped.status > 599) {
        throw new InvalidArgumentError("Invalid HTTP status");
      }
      result.statusCode = wrapped.status;
      for (const [key, item] of Object.entries(wrapped.headers)) {
        if (!["content-length", "transfer-encoding", "connection"].includes(key.toLowerCase())) result.setHeader(key, item);
      }
      if (Buffer.isBuffer(wrapped.body) || wrapped.body instanceof Uint8Array || typeof wrapped.body === "string") {
        result.end(wrapped.body);
      } else {
        if (!result.hasHeader("content-type")) result.setHeader("content-type", "application/json");
        result.end(JSON.stringify(wrapped.body ?? null));
      }
    } catch {
      if (!result.headersSent) result.writeHead(500);
      result.end();
    }
  }

  async close(): Promise<void> {
    if (this.closed) return;
    this.closed = true;
    if (this.server) {
      const server = this.server;
      await new Promise<void>((resolve) => { server.close(() => resolve()); server.closeAllConnections(); });
    }
    await Promise.all([...this.deployments.keys()].map((name) => this.remove(name)));
  }
}
