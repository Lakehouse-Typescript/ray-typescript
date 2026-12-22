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
  private readonly listeners = new Set<() => void>();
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
    this.notify();
  }

  fail(id: string, error: unknown): void {
    const entry = this.entry(id);
    if (entry.state !== "pending") return;
    this.entries.set(id, { state: "failed", error: toWireError(error) });
    this.notify();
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

  private notify(): void {
    for (const listener of [...this.listeners]) listener();
  }

  async wait(ids: string[], numReturns: number, timeoutMs?: number, signal?: AbortSignal): Promise<{ ready: string[]; remaining: string[] }> {
    validateTimeout(timeoutMs);
    if (signal?.aborted) throw new TaskCancelledError("Operation was cancelled");
    if (!Number.isInteger(numReturns) || numReturns < 1 || numReturns > ids.length) {
      if (ids.length === 0 && numReturns === 0) return { ready: [], remaining: [] };
      throw new InvalidArgumentError("numReturns must be between 1 and the number of references");
    }
    if (new Set(ids).size !== ids.length) throw new InvalidArgumentError("Object references must be unique");
    for (const id of ids) this.entry(id);
    const result = (): { ready: string[]; remaining: string[] } => {
      const ready = ids.filter((id) => this.entry(id).state !== "pending").slice(0, numReturns);
      const selected = new Set(ready);
      return { ready, remaining: ids.filter((id) => !selected.has(id)) };
    };
    if (result().ready.length >= numReturns || timeoutMs === 0) return result();
    await new Promise<void>((resolve, reject) => {
      let timer: NodeJS.Timeout | undefined;
      const cleanup = (): void => {
        this.listeners.delete(check);
        signal?.removeEventListener("abort", onAbort);
        if (timer) clearTimeout(timer);
      };
      const check = (): void => {
        if (this.closed) {
          cleanup();
          reject(new UnavailableError("Object store is closed"));
        } else if (result().ready.length >= numReturns) {
          cleanup();
          resolve();
        }
      };
      const onAbort = (): void => { cleanup(); reject(new TaskCancelledError("Operation was cancelled")); };
      this.listeners.add(check);
      signal?.addEventListener("abort", onAbort, { once: true });
      if (timeoutMs !== undefined) {
        timer = setTimeout(() => { cleanup(); resolve(); }, Math.min(timeoutMs, 2_147_483_647));
      }
    });
    return result();
  }

  async get(id: string, timeoutMs?: number, signal?: AbortSignal): Promise<string> {
    const { ready } = await this.wait([id], 1, timeoutMs, signal);
    if (ready.length === 0) throw new GetTimeoutError(`Timed out waiting for object ${id}`);
    const entry = this.entry(id);
    if (entry.state === "failed") throw fromWireError(entry.error);
    if (entry.state !== "ready") throw new UnavailableError("Object is not ready");
    entry.access = ++this.clock;
    return (entry.data ?? readFileSync(entry.path!)).toString("base64");
  }

  stats(): { pending: number; ready: number; failed: number; memoryBytes: number; spilledBytes: number } {
    const counts = { pending: 0, ready: 0, failed: 0, memoryBytes: this.memoryBytes, spilledBytes: this.spilledBytes };
    for (const entry of this.entries.values()) counts[entry.state]++;
    return counts;
  }

  close(): void {
    this.closed = true;
    this.notify();
    this.entries.clear();
    if (this.directory) rmSync(this.directory, { recursive: true, force: true });
  }
}
