import { threadId } from "node:worker_threads";
import { getRuntimeContext } from "../../dist/index.js";

export function square(value) { return value * value; }
export function add(a, b) { return a + b; }
export function echo(value) { return value; }
export function identity() { return { threadId, context: getRuntimeContext() }; }
export async function delay(ms, value) {
  await new Promise((resolve) => setTimeout(resolve, ms));
  return value;
}
export function fail() { throw new RangeError("work failed"); }
export function crashOnce() {
  if (getRuntimeContext().attempt === 1) process.exit(23);
  return getRuntimeContext().attempt;
}
export function crashAlways() { process.exit(24); }
export function resourceIdentity() { return getRuntimeContext(); }

export class Counter {
  constructor(initial = 0) { this.value = initial; }
  increment(by = 1) { this.value += by; return this.value; }
  async incrementSlow(by, ms) {
    const before = this.value;
    await new Promise((resolve) => setTimeout(resolve, ms));
    this.value = before + by;
    return this.value;
  }
  read() { return this.value; }
  crash() { process.exit(25); }
  context() { return getRuntimeContext(); }
}

export class Broken { constructor() { throw new Error("bad constructor"); } }

export async function nestedSquare(value) {
  const { getRuntime } = await import("../../dist/index.js");
  const ray = getRuntime();
  return ray.get(ray.task("work", "square").remote(value));
}
export async function nestedMany(values) {
  const { getRuntime } = await import("../../dist/index.js");
  const ray = getRuntime();
  const refs = values.map((value) => ray.task("work", "square").remote(value));
  return ray.get(refs);
}
export async function nestedReference(value) {
  const { getRuntime } = await import("../../dist/index.js");
  return { result: getRuntime().task("work", "square").remote(value) };
}
export async function slowOnFirstAttempt() {
  const context = getRuntimeContext();
  if (context.attempt === 1) await new Promise((resolve) => setTimeout(resolve, 20_000));
  return context;
}

export function doubleValue(row) { return { ...row, value: row.value * 2 }; }
export function positive(row) { return row.value > 0; }
export function duplicate(row) { return [row, row]; }
export function batchValues(rows) { return rows.map((row) => ({ ...row, value: row.value + 1 })); }

export class Adder {
  constructor(offset) { this.offset = offset; }
  handle(value) { return value + this.offset; }
  multiply(value) { return value * this.offset; }
}

export function httpEcho(request) {
  return { rayServeResponse: true, status: 201, headers: { "x-workload": "echo" },
    body: { method: request.method, url: request.url, body: request.body.toString("utf8") } };
}

export async function train(config, context) {
  for (let step = 0; step < config.steps; step++) {
    await context.report({ loss: config.start - step, rank: context.worldRank },
      context.worldRank === 0 ? { step: step + 1 } : undefined);
  }
  return { rank: context.worldRank, size: context.worldSize, checkpoint: context.checkpoint };
}

export async function trainWithRetry(config, context) {
  if (context.attempt === 1 && context.worldRank === 1) {
    await context.report({ attempt: context.attempt });
    throw new Error("training failed");
  }
  await context.report({ attempt: context.attempt }, context.worldRank === 0 ? { saved: true } : undefined);
  return { attempt: context.attempt, previous: context.checkpoint };
}

export function objective(config) {
  if (config.x < 0) throw new Error("invalid trial");
  return { loss: (config.x - 2) ** 2 };
}

export async function iterativeObjective(config, context) {
  for (let step = 1; step <= 5; step++) await context.report({ loss: config.x / step }, { step });
}

export class ConcurrentCounter {
  constructor() { this.active = 0; }
  async inspect(ms) {
    const before = getRuntimeContext().taskId;
    const active = ++this.active;
    await new Promise((resolve) => setTimeout(resolve, ms));
    const after = getRuntimeContext().taskId;
    --this.active;
    return { before, after, active };
  }
}

export async function concurrentGets(values) {
  const { getRuntime } = await import("../../dist/index.js");
  const ray = getRuntime();
  const delay = ray.task("work", "delay");
  const refs = values.map(value => delay.remote(5, value));
  return Promise.all(refs.map(ref => ray.get(ref)));
}

export async function raceChildren() {
  const { getRuntime } = await import("../../dist/index.js");
  const ray = getRuntime();
  const blocked = ray.task("work", "square", { numCpus: 2 }).remote(5);
  const fast = ray.task("work", "square").remote(6);
  try { return await Promise.race([ray.get(blocked), ray.get(fast)]); }
  finally { await ray.cancel(blocked); }
}

export function workerArguments() { return process.execArgv; }
