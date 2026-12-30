import { randomUUID } from "node:crypto";
import { readFile } from "node:fs/promises";
import { deserialize } from "node:v8";
import type { PlacementGroup, RayRuntime } from "./client.js";
import type { ActorOptions, PlacementStrategy, TaskOptions } from "./protocol.js";
import { InvalidArgumentError } from "./errors.js";
import { requiredResources } from "./runtime/resources.js";
import type { TrainingReporter, TrainingSnapshot } from "./workers/train-worker.js";

export type { TrainingContext, TrainingReport, TrainingSnapshot } from "./workers/train-worker.js";

export interface ScalingConfig {
  numWorkers: number;
  resourcesPerWorker?: Pick<TaskOptions, "numCpus" | "numGpus" | "resources">;
}

export interface TrainingOptions {
  scaling: ScalingConfig;
  maxFailures?: number;
  checkpointPath?: string;
  reportTimeoutMs?: number;
  placementStrategy?: PlacementStrategy;
  placementTimeoutMs?: number;
  usePlacementGroup?: boolean;
}

export interface TrainingResult<T = unknown> extends TrainingSnapshot {
  results: T[];
  attempts: number;
}

function integer(value: number, name: string, minimum: number): void {
  if (!Number.isSafeInteger(value) || value < minimum) throw new InvalidArgumentError(`${name} must be an integer of at least ${minimum}`);
}

export class Trainer {
  constructor(private readonly ray: RayRuntime, private readonly options: TrainingOptions) {
    integer(options.scaling.numWorkers, "numWorkers", 1);
    integer(options.maxFailures ?? 0, "maxFailures", 0);
    integer(options.reportTimeoutMs ?? 60_000, "reportTimeoutMs", 1);
    integer(options.placementTimeoutMs ?? 60_000, "placementTimeoutMs", 1);
  }

  async fit<T = unknown>(module: string, exportName: string, config: unknown): Promise<TrainingResult<T>> {
    const { numWorkers, resourcesPerWorker = {} } = this.options.scaling;
    const maxFailures = this.options.maxFailures ?? 0;
    let checkpoint: unknown;
    if (this.options.checkpointPath) {
      try { checkpoint = deserialize(await readFile(this.options.checkpointPath)); }
      catch (error) {
        if ((error as NodeJS.ErrnoException).code !== "ENOENT") throw error;
      }
    }
    const resources = requiredResources(resourcesPerWorker, 1);
    let group: PlacementGroup | undefined;
    try {
      if (this.options.usePlacementGroup !== false && Object.values(resources).some((value) => value > 0)) {
        group = this.ray.createPlacementGroup(
          Array.from({ length: numWorkers }, () => resources),
          { strategy: this.options.placementStrategy ?? "PACK" },
        );
        await group.ready({ timeoutMs: this.options.placementTimeoutMs ?? 60_000 });
      }
      const name = `train-${randomUUID()}`;
      const actorOptions: ActorOptions = { name, numCpus: 0 };
      const reporter = this.ray.actor<typeof TrainingReporter>("__ray_train", "TrainingReporter", actorOptions)
        .remote(numWorkers, checkpoint, this.options.checkpointPath);
      try {
        for (let attempt = 1; ; attempt++) {
          await this.ray.get(reporter.reset.remote(attempt));
          const refs = Array.from({ length: numWorkers }, (_, rank) => {
            const task = this.ray.task<(...args: any[]) => T>("__ray_train", "runTrainingWorker", {
              ...resourcesPerWorker, ...(group ? group.options(rank) : {}), maxRetries: 0,
            });
            return task.remote(
              { module, exportName }, config, rank, numWorkers, attempt, checkpoint,
              name, this.ray.namespace, this.options.reportTimeoutMs ?? 60_000,
            );
          });
          try {
            const results = await this.ray.get(refs);
            const snapshot = await this.ray.get(reporter.snapshot.remote());
            return { ...snapshot, results: results as T[], attempts: attempt };
          } catch (error) {
            await Promise.allSettled(refs.map((ref) => this.ray.cancel(ref)));
            if (attempt > maxFailures) throw error;
            checkpoint = (await this.ray.get(reporter.snapshot.remote())).checkpoint;
          }
        }
      } finally { await reporter.$kill().catch(() => {}); }
    } finally { await group?.remove().catch(() => {}); }
  }
}
