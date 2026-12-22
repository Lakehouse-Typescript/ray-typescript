import { createHash, timingSafeEqual } from "node:crypto";
import { createServer } from "node:http";
import type { Server } from "node:http";
import { isIP } from "node:net";
import type { AddressInfo } from "node:net";
import {
  fromWireError, InvalidArgumentError, toWireError, UnavailableError,
} from "./errors.js";
import type { RpcDispatch, RpcMethod, RpcParams, RpcResult } from "./protocol.js";

const MAX_BODY_BYTES = 128 * 1024 * 1024;
const hash = (value: string): Buffer => createHash("sha256").update(value).digest();

export function normalizeAddress(address: string): string {
  let url: URL;
  try { url = new URL(address); } catch { throw new InvalidArgumentError("Invalid cluster address"); }
  if (!["http:", "https:"].includes(url.protocol) || url.username || url.password || url.search || url.hash || url.pathname !== "/") {
    throw new InvalidArgumentError("Cluster address must be an HTTP or HTTPS origin");
  }
  return url.origin;
}

export function isLoopback(host: string): boolean {
  return host === "localhost" || host === "::1" || (isIP(host) === 4 && host.startsWith("127."));
}

export function checkListenToken(host: string, token?: string): void {
  if (!isLoopback(host) && (!token || token.length < 24)) {
    throw new InvalidArgumentError("A token of at least 24 characters is required for non-loopback listeners");
  }
}

export class RpcServer {
  private readonly server: Server;

  constructor(token: string, dispatch: RpcDispatch) {
    const expected = hash(token);
    this.server = createServer(async (request, response) => {
      response.setHeader("content-type", "application/json");
      response.setHeader("cache-control", "no-store");
      const auth = request.headers.authorization;
      if (request.method !== "POST" || request.url !== "/rpc" || !auth?.startsWith("Bearer ") ||
          !timingSafeEqual(expected, hash(auth.slice(7)))) {
        response.writeHead(401).end(JSON.stringify({ ok: false, error: toWireError(new UnavailableError("Unauthorized")) }));
        return;
      }
      try {
        const chunks: Buffer[] = [];
        let length = 0;
        for await (const chunk of request) {
          const buffer = Buffer.isBuffer(chunk) ? chunk : Buffer.from(chunk as Uint8Array);
          length += buffer.length;
          if (length > MAX_BODY_BYTES) throw new InvalidArgumentError("Request body is too large");
          chunks.push(buffer);
        }
        const message = JSON.parse(Buffer.concat(chunks).toString("utf8")) as { method?: string; params?: unknown };
        if (!message || typeof message.method !== "string" || !message.params || typeof message.params !== "object") {
          throw new InvalidArgumentError("Invalid RPC request");
        }
        response.flushHeaders();
        const pulse = setInterval(() => { if (!response.destroyed) response.write(" "); }, 10_000);
        pulse.unref();
        response.once("close", () => clearInterval(pulse));
        try {
          const value = await dispatch(message.method as RpcMethod, message.params as RpcParams<RpcMethod>);
          response.end(JSON.stringify({ ok: true, value }));
        } finally { clearInterval(pulse); }
      } catch (error) {
        if (!response.destroyed) response.end(JSON.stringify({ ok: false, error: toWireError(error) }));
      }
    });
    this.server.requestTimeout = 0;
    this.server.headersTimeout = 15_000;
  }

  async listen(host: string, port: number, advertiseHost?: string): Promise<string> {
    await new Promise<void>((resolve, reject) => {
      const onError = (error: Error): void => reject(error);
      this.server.once("error", onError);
      this.server.listen(port, host, () => { this.server.off("error", onError); resolve(); });
    });
    const address = this.server.address() as AddressInfo;
    let publicHost = advertiseHost ?? host;
    if (publicHost === "0.0.0.0" || publicHost === "::") publicHost = "127.0.0.1";
    if (publicHost.includes(":") && !publicHost.startsWith("[")) publicHost = `[${publicHost}]`;
    return `http://${publicHost}:${address.port}`;
  }

  async close(): Promise<void> {
    if (!this.server.listening) return;
    await new Promise<void>((resolve) => {
      this.server.close(() => resolve());
      this.server.closeAllConnections();
    });
  }
}

export function remoteDispatch(address: string, token: string, signal?: AbortSignal): RpcDispatch {
  const url = `${normalizeAddress(address)}/rpc`;
  return async <M extends RpcMethod>(method: M, params: RpcParams<M>): Promise<RpcResult<M>> => {
    let response: Response;
    try {
      response = await fetch(url, {
        method: "POST",
        headers: { "content-type": "application/json", authorization: `Bearer ${token}` },
        body: JSON.stringify({ method, params }),
        ...(signal ? { signal } : {}),
      });
    } catch (error) {
      throw new UnavailableError("Cannot reach the cluster endpoint", { cause: error });
    }
    let body: { ok: boolean; value?: RpcResult<M>; error?: import("./errors.js").WireError };
    try { body = await response.json() as typeof body; }
    catch (error) { throw new UnavailableError("Invalid cluster response", { cause: error }); }
    if (!body.ok || !response.ok) {
      if (body.error) throw fromWireError(body.error);
      throw new UnavailableError(`Cluster endpoint returned HTTP ${response.status}`);
    }
    return body.value as RpcResult<M>;
  };
}
