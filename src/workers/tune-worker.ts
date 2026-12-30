import { getRuntime } from "../client.js";
import { InvalidArgumentError } from "../errors.js";
import { loadRegisteredExport } from "../runtime/module-registry.js";
import type { WorkDefinition } from "../protocol.js";

export type MetricMode = "min" | "max";

export interface AshaOptions {
  gracePeriod?: number;
  reductionFactor?: number;
  maxIterations?: number;
  minSamples?: number;
}

export interface TrialResult {
  id: string;
  config: Record<string, unknown>;
  status: "PENDING" | "RUNNING" | "TERMINATED" | "STOPPED" | "ERROR";
  metrics: Record<string, unknown>;
  iterations: number;
  checkpoint?: unknown;
  error?: string;
}

export interface TrialContext {
  trialId: string;
  report(metrics: Record<string, unknown>, checkpoint?: unknown): Promise<void>;
}

export class TrialController {
  private readonly trials = new Map<string, TrialResult>();
  private readonly rungs = new Map<number, number[]>();

  constructor(
    private readonly metric: string,
    private readonly mode: MetricMode,
    private readonly asha?: AshaOptions,
  ) {}

  add(id: string, config: Record<string, unknown>): void {
    this.trials.set(id, { id, config, status: "RUNNING", metrics: {}, iterations: 0 });
  }

  report(id: string, metrics: Record<string, unknown>, checkpoint?: unknown): boolean {
    const trial = this.trials.get(id);
    if (!trial || trial.status !== "RUNNING" || !metrics || typeof metrics !== "object") {
      throw new InvalidArgumentError("Invalid trial report");
    }
    trial.metrics = metrics;
    trial.iterations++;
    if (checkpoint !== undefined) trial.checkpoint = checkpoint;
    if (!this.asha) return true;
    const iteration = trial.iterations;
    if (this.asha.maxIterations !== undefined && iteration >= this.asha.maxIterations) return false;
    const grace = this.asha.gracePeriod ?? 1;
    const factor = this.asha.reductionFactor ?? 3;
    let rung = grace;
    while (rung < iteration && rung <= Number.MAX_SAFE_INTEGER / factor) rung *= factor;
    if (rung !== iteration) return true;
    const value = metrics[this.metric];
    if (typeof value !== "number" || !Number.isFinite(value)) {
      throw new InvalidArgumentError(`ASHA requires a finite numeric metric ${this.metric}`);
    }
    const scores = this.rungs.get(rung) ?? [];
    scores.push(value);
    this.rungs.set(rung, scores);
    if (scores.length < (this.asha.minSamples ?? Math.ceil(factor))) return true;
    const ordered = [...scores].sort((a, b) => this.mode === "max" ? b - a : a - b);
    const cutoff = ordered[Math.max(0, Math.ceil(ordered.length / factor) - 1)]!;
    return this.mode === "max" ? value >= cutoff : value <= cutoff;
  }

  finish(id: string, status: "TERMINATED" | "STOPPED" | "ERROR", error?: string): void {
    const trial = this.trials.get(id);
    if (!trial) return;
    trial.status = status;
    if (error !== undefined) trial.error = error;
  }

  results(): TrialResult[] { return [...this.trials.values()]; }
}

class TrialStopped extends Error {}

export async function runTrial(
  definition: WorkDefinition, config: Record<string, unknown>, id: string,
  reporterName: string, namespace: string, metric: string,
): Promise<"TERMINATED" | "STOPPED"> {
  const ray = getRuntime();
  const reporter = await ray.getActor<TrialController>(reporterName, namespace);
  const context: TrialContext = {
    trialId: id,
    async report(metrics, checkpoint): Promise<void> {
      if (!await ray.get(reporter.report.remote(id, metrics, checkpoint))) throw new TrialStopped();
    },
  };
  const fn = await loadRegisteredExport(definition);
  try {
    const result = await Reflect.apply(fn, undefined, [config, context]) as unknown;
    if (typeof result === "number") await context.report({ [metric]: result });
    else if (result && typeof result === "object" && !Array.isArray(result)) {
      await context.report(result as Record<string, unknown>);
    }
    return "TERMINATED";
  } catch (error) {
    if (error instanceof TrialStopped) return "STOPPED";
    throw error;
  }
}
