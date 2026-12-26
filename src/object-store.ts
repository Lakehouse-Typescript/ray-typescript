import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import {
  fromWireError, GetTimeoutError, InvalidArgumentError, ObjectNotFoundError,
  toWireError, UnavailableError, TaskCancelledError,
} from "./errors.js";
import type { WireError } from "./errors.js";

type Entry =
  | { state: "pending" }
  | { state: "ready"; data?: Buffer; path?: string; size: number; access: number }
  | { state: "failed"; error: WireError };

export function validateTimeout(timeoutMs: number | undefined): void {
  if (timeoutMs !== undefined && (!Number.isFinite(timeoutMs) || timeoutMs < 0)) {
    throw new InvalidArgumentError("timeoutMs must be finite and nonnegative");
  }
}

export class ObjectStore {
  private readonly entries = new Map<string, Entry>();
  private readonly listeners = new Map<string, Set<(id: string) => void>>();
  private memoryBytes = 0;
  private spilledBytes = 0;
  private clock = 0;
  private directory: string | undefined;
  private closed = false;

  constructor(private readonly maxMemoryBytes = 256 * 1024 * 1024) {
    if (!Number.isSafeInteger(maxMemoryBytes) || maxMemoryBytes < 0) {
      throw new InvalidArgumentError("maxMemoryBytes must be a nonnegative safe integer");
    }
  }

  create(id: string): void {
    if (this.closed) throw new UnavailableError("Object store is closed");
    if (this.entries.has(id)) throw new InvalidArgumentError(`Object ${id} already exists`);
    this.entries.set(id, { state: "pending" });
  }

  complete(id: string, value: string): void {
    const entry = this.entry(id);
    if (entry.state !== "pending") return;
    const data = Buffer.from(value, "base64");
    this.entries.set(id, { state: "ready", data, size: data.length, access: ++this.clock });
    this.memoryBytes += data.length;
    try {
      this.spill();
    } catch (error) {
      this.entries.set(id, { state: "failed", error: toWireError(error) });
      this.memoryBytes -= data.length;
    }
    this.notify(id);
  }

  fail(id: string, error: unknown): void {
    const entry = this.entry(id);
    if (entry.state !== "pending") return;
    this.entries.set(id, { state: "failed", error: toWireError(error) });
    this.notify(id);
  }

  private entry(id: string): Entry {
    const entry = this.entries.get(id);
    if (!entry) throw new ObjectNotFoundError(`Object ${id} was not found`);
    return entry;
  }

  isPending(id: string): boolean { return this.entry(id).state === "pending"; }

  private spill(): void {
    while (this.memoryBytes > this.maxMemoryBytes) {
      let oldest: Extract<Entry, { state: "ready" }> | undefined;
      for (const entry of this.entries.values()) {
        if (entry.state === "ready" && entry.data && (!oldest || entry.access < oldest.access)) oldest = entry;
      }
      if (!oldest?.data) return;
      this.directory ??= mkdtempSync(join(tmpdir(), "ray-ts-"));
      const path = join(this.directory, randomUUID());
      writeFileSync(path, oldest.data, { mode: 0o600 });
      oldest.path = path;
      delete oldest.data;
      this.memoryBytes -= oldest.size;
      this.spilledBytes += oldest.size;
    }
  }

  private notify(id: string): void {
    const listeners = this.listeners.get(id);
    if (!listeners) return;
    this.listeners.delete(id);
    for (const listener of listeners) listener(id);
  }

  // Each object settles once. Subscribe only to the pending IDs in this request.
  private waitForPending(
    pending: Set<string>, needed: number, mode: "get" | "wait", timeoutMs?: number, signal?: AbortSignal,
  ): Promise<void> {
    return new Promise<void>((resolve, reject) => {
      let timer: NodeJS.Timeout | undefined;
      const finish = (error?: Error): void => {
        for (const id of pending) {
          const listeners = this.listeners.get(id)!;
          listeners.delete(onReady);
          if (!listeners.size) this.listeners.delete(id);
        }
        signal?.removeEventListener("abort", onAbort);
        if (timer) clearTimeout(timer);
        if (error) reject(error);
        else resolve();
      };
      const onReady = (id: string): void => {
        pending.delete(id);
        if (this.closed) return finish(new UnavailableError("Object store is closed"));
        // A failed object counts as ready for wait, but rejects a get immediately.
        if (mode === "get") {
          const entry = this.entry(id);
          if (entry.state === "failed") return finish(fromWireError(entry.error));
        }
        if (--needed === 0) finish();
      };
      const onAbort = (): void => finish(new TaskCancelledError("Operation was cancelled"));
      for (const id of pending) {
        let listeners = this.listeners.get(id);
        if (!listeners) {
          listeners = new Set();
          this.listeners.set(id, listeners);
        }
        listeners.add(onReady);
      }
      signal?.addEventListener("abort", onAbort, { once: true });
      if (timeoutMs !== undefined) {
        timer = setTimeout(() => finish(), Math.min(timeoutMs, 2_147_483_647));
      }
    });
  }

  async wait(ids: string[], numReturns: number, timeoutMs?: number, signal?: AbortSignal): Promise<{ ready: string[]; remaining: string[] }> {
    validateTimeout(timeoutMs);
    if (signal?.aborted) throw new TaskCancelledError("Operation was cancelled");
    if (!Number.isInteger(numReturns) || numReturns < 1 || numReturns > ids.length) {
      if (ids.length === 0 && numReturns === 0) return { ready: [], remaining: [] };
      throw new InvalidArgumentError("numReturns must be between 1 and the number of references");
    }
    const pending = new Set(ids);
    if (pending.size !== ids.length) throw new InvalidArgumentError("Object references must be unique");
    let needed = numReturns;
    for (const id of ids) {
      if (this.isPending(id)) continue;
      pending.delete(id);
      needed--;
    }
    if (needed > 0 && timeoutMs !== 0) await this.waitForPending(pending, needed, "wait", timeoutMs, signal);

    // Several objects can settle in the same turn. Select in input order.
    const ready: string[] = [];
    const remaining: string[] = [];
    for (const id of ids) {
      if (ready.length < numReturns && !this.isPending(id)) ready.push(id);
      else remaining.push(id);
    }
    return { ready, remaining };
  }

  async get(id: string, timeoutMs?: number, signal?: AbortSignal): Promise<string> {
    return (await this.getMany([id], timeoutMs, signal))[0]!;
  }

  async getMany(ids: string[], timeoutMs?: number, signal?: AbortSignal): Promise<string[]> {
    validateTimeout(timeoutMs);
    if (signal?.aborted) throw new TaskCancelledError("Operation was cancelled");
    if (timeoutMs !== 0) {
      const pending = new Set<string>();
      for (const id of ids) {
        const entry = this.entry(id);
        if (entry.state === "failed") throw fromWireError(entry.error);
        if (entry.state === "pending") pending.add(id);
      }
      if (pending.size) await this.waitForPending(pending, pending.size, "get", timeoutMs, signal);
    }

    return ids.map((id) => {
      const entry = this.entry(id);
      if (entry.state === "pending") throw new GetTimeoutError(`Timed out waiting for object ${id}`);
      if (entry.state === "failed") throw fromWireError(entry.error);
      entry.access = ++this.clock;
      return (entry.data ?? readFileSync(entry.path!)).toString("base64");
    });
  }

  stats(): { pending: number; ready: number; failed: number; memoryBytes: number; spilledBytes: number } {
    const counts = { pending: 0, ready: 0, failed: 0, memoryBytes: this.memoryBytes, spilledBytes: this.spilledBytes };
    for (const entry of this.entries.values()) counts[entry.state]++;
    return counts;
  }

  close(): void {
    this.closed = true;
    for (const id of this.listeners.keys()) this.notify(id);
    this.entries.clear();
    if (this.directory) rmSync(this.directory, { recursive: true, force: true });
  }
}
