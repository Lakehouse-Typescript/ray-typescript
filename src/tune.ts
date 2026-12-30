import { randomUUID } from "node:crypto";
import type { RayRuntime } from "./client.js";
import type { ObjectRef } from "./object-ref.js";
import type { TaskOptions } from "./protocol.js";
import { InvalidArgumentError } from "./errors.js";
import type { AshaOptions, MetricMode, TrialController, TrialResult } from "./workers/tune-worker.js";

export type { AshaOptions, MetricMode, TrialContext, TrialResult } from "./workers/tune-worker.js";

export type Domain = (
  | { kind: "choice" | "grid"; values: unknown[] }
  | { kind: "uniform" | "logUniform"; min: number; max: number }
  | { kind: "randInt"; min: number; max: number }
) & { readonly rayTuneDomain: true };

export function choice(...values: unknown[]): Domain {
  if (!values.length) throw new InvalidArgumentError("choice requires at least one value");
  return { rayTuneDomain: true, kind: "choice", values };
}

export function gridSearch(...values: unknown[]): Domain {
  if (!values.length) throw new InvalidArgumentError("gridSearch requires at least one value");
  return { rayTuneDomain: true, kind: "grid", values };
}

function range(kind: "uniform" | "logUniform" | "randInt", min: number, max: number): Domain {
  if (!Number.isFinite(min) || !Number.isFinite(max) || min >= max ||
      (kind === "logUniform" && min <= 0) ||
      (kind === "randInt" && (!Number.isSafeInteger(min) || !Number.isSafeInteger(max)))) {
    throw new InvalidArgumentError(`Invalid ${kind} range`);
  }
  return { rayTuneDomain: true, kind, min, max };
}

export const uniform = (min: number, max: number): Domain => range("uniform", min, max);
export const logUniform = (min: number, max: number): Domain => range("logUniform", min, max);
export const randInt = (min: number, max: number): Domain => range("randInt", min, max);

export interface TuneOptions {
  metric: string;
  mode: MetricMode;
  numSamples?: number;
  maxConcurrent?: number;
  seed?: number;
  scheduler?: "fifo" | AshaOptions;
  resourcesPerTrial?: TaskOptions;
}

function integer(value: number, name: string): void {
  if (!Number.isSafeInteger(value) || value < 1) throw new InvalidArgumentError(`${name} must be a positive integer`);
}

function random(seed: number): () => number {
  let state = seed >>> 0 || 0x9e3779b9;
  return () => {
    state ^= state << 13;
    state ^= state >>> 17;
    state ^= state << 5;
    return (state >>> 0) / 0x1_0000_0000;
  };
}

function isDomain(value: unknown): value is Domain {
  return !!value && typeof value === "object" && "rayTuneDomain" in value && value.rayTuneDomain === true &&
    "kind" in value && ["choice", "grid", "uniform", "logUniform", "randInt"].includes(String(value.kind));
}

function sample(domain: Domain, rng: () => number): unknown {
  if ("values" in domain) return domain.values[Math.floor(rng() * domain.values.length)];
  const draw = rng();
  const value = domain.min + draw * (domain.max - domain.min);
  if (domain.kind === "randInt") return Math.floor(value);
  if (domain.kind === "logUniform") return Math.exp(Math.log(domain.min) + draw * (Math.log(domain.max) - Math.log(domain.min)));
  return value;
}

export function sampleSpace(space: Record<string, unknown>, numSamples = 1, seed = 1): Record<string, unknown>[] {
  integer(numSamples, "numSamples");
  if (!Number.isSafeInteger(seed)) throw new InvalidArgumentError("seed must be an integer");
  const rng = random(seed);
  const entries = Object.entries(space);
  // Count the Cartesian product before allocating configs or drawing samples.
  let trials = numSamples;
  for (const [, value] of entries) {
    if (!isDomain(value) || value.kind !== "grid") continue;
    if (!value.values.length) throw new InvalidArgumentError("Empty grid");
    trials *= value.values.length;
  }
  if (trials > 100_000) throw new InvalidArgumentError("Search exceeds 100000 trials");
  const result: Record<string, unknown>[] = [];
  for (let repeat = 0; repeat < numSamples; repeat++) {
    let configs: Record<string, unknown>[] = [{}];
    for (const [key, value] of entries) {
      if (isDomain(value) && value.kind === "grid") {
        configs = configs.flatMap((config) => value.values.map((item) => ({ ...config, [key]: item })));
      } else {
        configs = configs.map((config) => ({ ...config, [key]: isDomain(value) ? sample(value, rng) : value }));
      }
    }
    for (const config of configs) result.push(config);
  }
  return result;
}

export class ResultGrid implements Iterable<TrialResult> {
  constructor(readonly results: TrialResult[], private readonly metric: string, private readonly mode: MetricMode) {}
  get length(): number { return this.results.length; }
  [Symbol.iterator](): Iterator<TrialResult> { return this.results[Symbol.iterator](); }

  getBestResult(metric = this.metric, mode = this.mode): TrialResult {
    const valid = this.results.filter((result) => result.status !== "ERROR" &&
      typeof result.metrics[metric] === "number" && Number.isFinite(result.metrics[metric]));
    if (!valid.length) throw new InvalidArgumentError(`No results contain a finite metric ${metric}`);
    return valid.reduce((best, current) =>
      (mode === "max" ? Number(current.metrics[metric]) > Number(best.metrics[metric])
        : Number(current.metrics[metric]) < Number(best.metrics[metric])) ? current : best);
  }
}

export class Tuner {
  constructor(private readonly ray: RayRuntime, private readonly options: TuneOptions) {
    if (!options.metric || !["min", "max"].includes(options.mode)) throw new InvalidArgumentError("A metric and mode are required");
    integer(options.numSamples ?? 1, "numSamples");
    integer(options.maxConcurrent ?? 4, "maxConcurrent");
    if (options.scheduler && options.scheduler !== "fifo") {
      integer(options.scheduler.gracePeriod ?? 1, "gracePeriod");
      integer(options.scheduler.reductionFactor ?? 3, "reductionFactor");
      if ((options.scheduler.reductionFactor ?? 3) < 2) throw new InvalidArgumentError("reductionFactor must be at least 2");
      if (options.scheduler.maxIterations !== undefined) integer(options.scheduler.maxIterations, "maxIterations");
      if (options.scheduler.minSamples !== undefined) integer(options.scheduler.minSamples, "minSamples");
    }
  }

  async fit(module: string, exportName: string, space: Record<string, unknown>): Promise<ResultGrid> {
    const configs = sampleSpace(space, this.options.numSamples ?? 1, this.options.seed ?? 1);
    const name = `tune-${randomUUID()}`;
    const scheduler = this.options.scheduler && this.options.scheduler !== "fifo" ? this.options.scheduler : undefined;
    const controller = this.ray.actor<typeof TrialController>("__ray_tune", "TrialController", { name, numCpus: 0 })
      .remote(this.options.metric, this.options.mode, scheduler);
    const active = new Map<string, { id: string; ref: ObjectRef<"TERMINATED" | "STOPPED"> }>();
    const task = this.ray.task<(...args: any[]) => "TERMINATED" | "STOPPED">("__ray_tune", "runTrial", {
      ...this.options.resourcesPerTrial, maxRetries: this.options.resourcesPerTrial?.maxRetries ?? 0,
    });
    let next = 0;
    try {
      while (next < configs.length || active.size) {
        while (next < configs.length && active.size < (this.options.maxConcurrent ?? 4)) {
          const config = configs[next]!;
          const id = `trial-${String(next++).padStart(5, "0")}`;
          await this.ray.get(controller.add.remote(id, config));
          const ref = task.remote({ module, exportName }, config, id, name, this.ray.namespace, this.options.metric);
          active.set(ref.id, { id, ref });
        }
        if (!active.size) break;
        const { ready } = await this.ray.wait([...active.values()].map(({ ref }) => ref));
        const ref = ready[0]!;
        const trial = active.get(ref.id)!;
        try {
          const status = await this.ray.get(ref);
          await this.ray.get(controller.finish.remote(trial.id, status));
        } catch (error) {
          await this.ray.get(controller.finish.remote(trial.id, "ERROR", error instanceof Error ? error.message : String(error)));
        }
        active.delete(ref.id);
      }
      return new ResultGrid(await this.ray.get(controller.results.remote()), this.options.metric, this.options.mode);
    } finally {
      await Promise.allSettled([...active.values()].map(({ ref }) => this.ray.cancel(ref)));
      await controller.$kill().catch(() => {});
    }
  }
}
