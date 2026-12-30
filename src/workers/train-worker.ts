import { randomUUID } from "node:crypto";
import { mkdir, rename, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { serialize } from "node:v8";
import { getRuntime } from "../client.js";
import { InvalidArgumentError } from "../errors.js";
import { loadRegisteredExport } from "../runtime/module-registry.js";
import type { WorkDefinition } from "../protocol.js";

export interface TrainingReport {
  rank: number;
  step: number;
  attempt: number;
  metrics: Record<string, unknown>;
}

export interface TrainingSnapshot {
  reports: TrainingReport[];
  checkpoint?: unknown;
}

export interface TrainingContext {
  worldRank: number;
  worldSize: number;
  attempt: number;
  checkpoint: unknown;
  report(metrics: Record<string, unknown>, checkpoint?: unknown): Promise<void>;
}

export class TrainingReporter {
  private counts: number[];
  private readonly reports: TrainingReport[] = [];
  private checkpoint: unknown;
  private attempt = 1;

  constructor(private readonly worldSize: number, checkpoint: unknown, private readonly checkpointPath?: string) {
    this.counts = Array.from({ length: worldSize }, () => 0);
    this.checkpoint = checkpoint;
  }

  async report(rank: number, metrics: Record<string, unknown>, checkpoint?: unknown): Promise<number> {
    if (!Number.isInteger(rank) || rank < 0 || rank >= this.worldSize || !metrics || typeof metrics !== "object") {
      throw new InvalidArgumentError("Invalid training report");
    }
    const step = this.counts[rank]!;
    this.counts[rank] = step + 1;
    this.reports.push({ rank, step, attempt: this.attempt, metrics });
    if (rank === 0 && checkpoint !== undefined) {
      this.checkpoint = checkpoint;
      if (this.checkpointPath) {
        await mkdir(dirname(this.checkpointPath), { recursive: true });
        const temporary = `${this.checkpointPath}.${randomUUID()}.tmp`;
        await writeFile(temporary, serialize(checkpoint), { mode: 0o600 });
        await rename(temporary, this.checkpointPath);
      }
    }
    return step;
  }

  complete(step: number): boolean { return this.counts.every((count) => count > step); }

  reset(attempt: number): void {
    this.attempt = attempt;
    this.counts = Array.from({ length: this.worldSize }, () => 0);
  }

  snapshot(): TrainingSnapshot {
    return { reports: this.reports, ...(this.checkpoint !== undefined ? { checkpoint: this.checkpoint } : {}) };
  }
}

export async function runTrainingWorker(
  definition: WorkDefinition,
  config: unknown,
  rank: number,
  worldSize: number,
  attempt: number,
  checkpoint: unknown,
  reporterName: string,
  namespace: string,
  reportTimeoutMs: number,
): Promise<unknown> {
  const ray = getRuntime();
  const reporter = await ray.getActor<TrainingReporter>(reporterName, namespace);
  const context: TrainingContext = {
    worldRank: rank, worldSize, attempt, checkpoint,
    async report(metrics, savedCheckpoint): Promise<void> {
      const step = await ray.get(reporter.report.remote(rank, metrics, savedCheckpoint));
      const deadline = Date.now() + reportTimeoutMs;
      while (!await ray.get(reporter.complete.remote(step))) {
        if (Date.now() >= deadline) throw new Error("Training report barrier timed out");
        await ray.sleep(25);
      }
    },
  };
  const fn = await loadRegisteredExport(definition);
  return Reflect.apply(fn, undefined, [config, context]) as unknown;
}
