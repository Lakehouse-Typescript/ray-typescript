import { mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { randomUUID } from "node:crypto";
import {
  fromWireError, GetTimeoutError, InvalidArgumentError, ObjectNotFoundError,
  toWireError, UnavailableError, TaskCancelledError,
} from "../errors.js";
import type { WireError } from "../errors.js";

interface Resident {
  state: "ready";
  id: string;
  data: Buffer;
  older: Resident | undefined;
  newer: Resident | undefined;
}

type Entry =
  | { state: "pending" }
  | Resident
  | { state: "ready"; path: string }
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
  private oldest: Resident | undefined;
  private newest: Resident | undefined;
  private ready = 0;
  private failed = 0;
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

  complete(id: string, value: string): boolean {
    const entry = this.entry(id);
    if (entry.state !== "pending") return entry.state === "ready";
    try {
      const data = Buffer.from(value, "base64");
      if (data.length > this.maxMemoryBytes) {
        // This value cannot fit even in an empty cache. Leave hot objects alone.
        this.spill(id, data);
      } else {
        while (this.memoryBytes + data.length > this.maxMemoryBytes) {
          const oldest = this.oldest!;
          // Keep the resident value readable until its write succeeds.
          this.spill(oldest.id, oldest.data);
          this.unlink(oldest);
          this.memoryBytes -= oldest.data.length;
        }
        const resident: Resident = { state: "ready", id, data, older: undefined, newer: undefined };
        this.entries.set(id, resident);
        this.append(resident);
        this.memoryBytes += data.length;
      }
    } catch (error) {
      this.fail(id, error);
      return false;
    }
    this.ready++;
    this.notify(id);
    return true;
  }

  fail(id: string, error: unknown): void {
    const entry = this.entry(id);
    if (entry.state !== "pending") return;
    this.entries.set(id, { state: "failed", error: toWireError(error) });
    this.failed++;
    this.notify(id);
  }

  private entry(id: string): Entry {
    const entry = this.entries.get(id);
    if (!entry) throw new ObjectNotFoundError(`Object ${id} was not found`);
    return entry;
  }

  isPending(id: string): boolean { return this.entry(id).state === "pending"; }

  // Keep only resident objects in recency order. Both reads and evictions
  // touch a constant number of entries regardless of the spill history.
  private unlink(entry: Resident): void {
    if (entry.older) entry.older.newer = entry.newer;
    else this.oldest = entry.newer;
    if (entry.newer) entry.newer.older = entry.older;
    else this.newest = entry.older;
  }

  private append(entry: Resident): void {
    entry.older = this.newest;
    entry.newer = undefined;
    if (this.newest) this.newest.newer = entry;
    else this.oldest = entry;
    this.newest = entry;
  }

  private spill(id: string, data: Buffer): void {
    this.directory ??= mkdtempSync(join(tmpdir(), "ray-ts-"));
    const path = join(this.directory, randomUUID());
    try {
      writeFileSync(path, data, { mode: 0o600 });
    } catch (error) {
      try { rmSync(path, { force: true }); } catch { /* Retry cleanup at close. */ }
      throw error;
    }
    this.entries.set(id, { state: "ready", path });
    this.spilledBytes += data.length;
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

    let spilled: Map<string, string> | undefined;
    return ids.map((id) => {
      const entry = this.entry(id);
      if (entry.state === "pending") throw new GetTimeoutError(`Timed out waiting for object ${id}`);
      if (entry.state === "failed") throw fromWireError(entry.error);
      if ("path" in entry) {
        const cached = spilled?.get(id);
        if (cached !== undefined) return cached;
        const value = readFileSync(entry.path).toString("base64");
        if (ids.length > 1) (spilled ??= new Map()).set(id, value);
        return value;
      }
      if (entry !== this.newest) {
        this.unlink(entry);
        this.append(entry);
      }
      return entry.data.toString("base64");
    });
  }

  stats(): { pending: number; ready: number; failed: number; memoryBytes: number; spilledBytes: number } {
    return {
      pending: this.entries.size - this.ready - this.failed, ready: this.ready, failed: this.failed,
      memoryBytes: this.memoryBytes, spilledBytes: this.spilledBytes,
    };
  }

  close(): void {
    this.closed = true;
    for (const id of this.listeners.keys()) this.notify(id);
    this.entries.clear();
    this.oldest = this.newest = undefined;
    this.ready = this.failed = this.memoryBytes = this.spilledBytes = 0;
    if (this.directory) rmSync(this.directory, { recursive: true, force: true });
  }
}
