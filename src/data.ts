import { join } from "node:path";
import type { BasicType } from "hyparquet-writer";
import type { RayRuntime } from "./client.js";
import type { ObjectRef } from "./object-ref.js";
import type { Aggregate, DataStep } from "./data-ops.js";
import { InvalidArgumentError } from "./errors.js";

export type { Aggregate } from "./data-ops.js";

type Step = DataStep
  | { kind: "limit"; count: number }
  | { kind: "repartition"; count: number }
  | { kind: "sort"; key: string; descending: boolean }
  | { kind: "aggregate"; key: string; aggregations: Record<string, Aggregate> };

type Block = ObjectRef<unknown[]>;
type Source = () => Promise<Block[]>;

function positiveInteger(value: number, name: string, allowZero = false): void {
  if (!Number.isSafeInteger(value) || value < (allowZero ? 0 : 1)) {
    throw new InvalidArgumentError(`${name} must be a ${allowZero ? "nonnegative" : "positive"} integer`);
  }
}

export class Dataset<T> {
  private materialized: Promise<Block[]> | undefined;

  constructor(private readonly ray: RayRuntime, private readonly source: Source, private readonly steps: Step[] = []) {}

  private derive<U>(step: Step): Dataset<U> {
    if (this.materialized) return new Dataset<U>(this.ray, () => this.blocks(), [step]);
    return new Dataset<U>(this.ray, this.source, [...this.steps, step]);
  }

  map<U>(module: string, exportName: string): Dataset<U> {
    return this.derive({ kind: "map", definition: { module, exportName } });
  }

  filter(module: string, exportName: string): Dataset<T> {
    return this.derive({ kind: "filter", definition: { module, exportName } });
  }

  flatMap<U>(module: string, exportName: string): Dataset<U> {
    return this.derive({ kind: "flatMap", definition: { module, exportName } });
  }

  mapBatches<U>(module: string, exportName: string, batchSize?: number): Dataset<U> {
    if (batchSize !== undefined) positiveInteger(batchSize, "batchSize");
    return this.derive({ kind: "mapBatches", definition: { module, exportName }, ...(batchSize ? { batchSize } : {}) });
  }

  limit(count: number): Dataset<T> {
    positiveInteger(count, "count", true);
    return this.derive({ kind: "limit", count });
  }

  repartition(count: number): Dataset<T> {
    positiveInteger(count, "count");
    return this.derive({ kind: "repartition", count });
  }

  sort(key: keyof T & string, descending = false): Dataset<T> {
    return this.derive({ kind: "sort", key, descending });
  }

  aggregateBy(key: keyof T & string, aggregations: Record<string, Aggregate>): Dataset<Record<string, unknown>> {
    return this.derive({ kind: "aggregate", key, aggregations });
  }

  union(other: Dataset<T>): Dataset<T> {
    if (other.ray.clusterId !== this.ray.clusterId) throw new InvalidArgumentError("Datasets belong to different clusters");
    return new Dataset(this.ray, async () => (await Promise.all([this.blocks(), other.blocks()])).flat());
  }

  private task(name: string) { return this.ray.task<(...args: any[]) => any>("__ray_data", name); }

  private async lengths(blocks: Block[]): Promise<number[]> {
    return this.ray.get(blocks.map((block) => this.task("blockLength").remote(block)));
  }

  private async limited(blocks: Block[], count: number): Promise<Block[]> {
    if (!count) return [];
    const lengths = await this.lengths(blocks);
    const result: Block[] = [];
    let remaining = count;
    for (let index = 0; index < blocks.length && remaining > 0; index++) {
      const block = blocks[index]!;
      const length = lengths[index]!;
      if (length <= remaining) result.push(block);
      else result.push(this.task("sliceBlock").remote(block, 0, remaining));
      remaining -= length;
    }
    return result;
  }

  private async partitioned(blocks: Block[], count: number): Promise<Block[]> {
    const lengths = await this.lengths(blocks);
    const total = lengths.reduce((sum, length) => sum + length, 0);
    const result: Block[] = [];
    let blockIndex = 0;
    let offset = 0;
    for (let partition = 0; partition < count; partition++) {
      let remaining = Math.floor(total / count) + (partition < total % count ? 1 : 0);
      const parts: Block[] = [];
      while (remaining > 0 && blockIndex < blocks.length) {
        const block = blocks[blockIndex]!;
        const length = lengths[blockIndex]!;
        const take = Math.min(remaining, length - offset);
        if (take > 0) {
          parts.push(offset === 0 && take === length ? block : this.task("sliceBlock").remote(block, offset, offset + take));
          offset += take;
          remaining -= take;
        }
        if (offset === length) { blockIndex++; offset = 0; }
      }
      result.push(parts.length === 0 ? this.ray.put([]) : parts.length === 1 ? parts[0]! : this.task("concatBlocks").remote(...parts));
    }
    return result;
  }

  private async grouped(blocks: Block[], key: string, aggregations: Record<string, Aggregate>): Promise<Block> {
    if (blocks.length < 2) return this.task("aggregateBlocks").remote(key, aggregations, ...blocks);
    let level = blocks.map(block => this.task("aggregateBlock").remote(key, aggregations, block));
    const fanIn = 8;
    while (level.length > 1) {
      const next = [];
      for (let start = 0; start < level.length; start += fanIn) {
        const inputs = level.slice(start, start + fanIn);
        next.push(inputs.length === 1 ? inputs[0]! : this.task("mergeGroups").remote(...inputs));
      }
      level = next;
    }
    const groups = level[0]!;
    if (Object.values(aggregations).some(a => a.op === "sum" || a.op === "mean")) {
      let totals = this.task("orderedTotals").remote(groups, aggregations);
      if (await this.ray.get(this.task("hasTotals").remote(totals))) {
        for (const block of blocks) totals = this.task("addOrderedBlock").remote(key, totals, block);
        return this.task("finishGroups").remote(key, aggregations, groups, totals);
      }
    }
    return this.task("finishGroups").remote(key, aggregations, groups);
  }

  private blocks(): Promise<Block[]> {
    this.materialized ??= (async () => {
      let blocks = await this.source();
      let transforms: DataStep[] = [];
      const flush = (): void => {
        if (!transforms.length) return;
        blocks = blocks.map((block) => this.task("applyBlock").remote(block, transforms));
        transforms = [];
      };
      for (const step of this.steps) {
        if (step.kind === "map" || step.kind === "filter" || step.kind === "flatMap" || step.kind === "mapBatches") {
          transforms.push(step);
          continue;
        }
        flush();
        if (step.kind === "limit") blocks = await this.limited(blocks, step.count);
        else if (step.kind === "repartition") blocks = await this.partitioned(blocks, step.count);
        else if (step.kind === "sort") {
          blocks = [this.task("sortBlocks").remote(step.key, step.descending, ...blocks)];
        } else if (step.kind === "aggregate") {
          blocks = [await this.grouped(blocks, step.key, step.aggregations)];
        }
      }
      flush();
      return blocks;
    })();
    return this.materialized;
  }

  async materialize(): Promise<this> { await this.lengths(await this.blocks()); return this; }

  async count(): Promise<number> { return (await this.lengths(await this.blocks())).reduce((sum, length) => sum + length, 0); }

  async take(count: number): Promise<T[]> {
    positiveInteger(count, "count", true);
    const blocks = await this.limited(await this.blocks(), count);
    return (await this.ray.get(blocks)).flat() as T[];
  }

  async takeAll(): Promise<T[]> { return (await this.ray.get(await this.blocks())).flat() as T[]; }

  async *iterBatches(batchSize = 1024): AsyncGenerator<T[]> {
    positiveInteger(batchSize, "batchSize");
    let batch: T[] = [];
    for (const block of await this.blocks()) {
      for (const row of await this.ray.get(block) as T[]) {
        batch.push(row);
        if (batch.length === batchSize) { yield batch; batch = []; }
      }
    }
    if (batch.length) yield batch;
  }

  async writeJsonLines(directory: string): Promise<string[]> {
    const blocks = await this.blocks();
    return this.ray.get(blocks.map((block, index) => this.task("writeJsonLinesBlock").remote(
      block, join(directory, `part-${String(index).padStart(5, "0")}.jsonl`),
    )));
  }

  async writeParquet(directory: string, types: Record<string, BasicType> = {}): Promise<string[]> {
    const blocks = await this.blocks();
    const lengths = await this.lengths(blocks);
    return this.ray.get(blocks.flatMap((block, index) => lengths[index] ? [this.task("writeParquetBlock").remote(
      block, join(directory, `part-${String(index).padStart(5, "0")}.parquet`), types,
    )] : []));
  }
}

export function fromItems<T>(ray: RayRuntime, items: readonly T[], options: { parallelism?: number } = {}): Dataset<T> {
  const parallelism = options.parallelism ?? Math.max(1, Math.min(items.length, 8));
  positiveInteger(parallelism, "parallelism");
  const blocks: Block[] = [];
  const blockCount = Math.min(parallelism, items.length);
  for (let index = 0; index < blockCount; index++) {
    const start = Math.floor(index * items.length / blockCount);
    const end = Math.floor((index + 1) * items.length / blockCount);
    blocks.push(ray.put(items.slice(start, end)));
  }
  return new Dataset(ray, async () => blocks);
}

function readFiles<T>(ray: RayRuntime, paths: string | readonly string[], operation: string, options: unknown[] = []): Dataset<T> {
  const files = typeof paths === "string" ? [paths] : [...paths];
  return new Dataset(ray, async () => files.map((path) =>
    ray.task<(...args: any[]) => unknown[]>("__ray_data", operation).remote(path, ...options)));
}

export function readJsonLines<T = Record<string, unknown>>(ray: RayRuntime, paths: string | readonly string[]): Dataset<T> {
  return readFiles(ray, paths, "readJsonLinesBlock");
}

export function readCsv(ray: RayRuntime, paths: string | readonly string[]): Dataset<Record<string, string>> {
  return readFiles(ray, paths, "readCsvBlock");
}

export function readParquet<T = Record<string, unknown>>(
  ray: RayRuntime, paths: string | readonly string[], options: { columns?: string[] } = {},
): Dataset<T> {
  return readFiles(ray, paths, "readParquetBlock", options.columns ? [options.columns] : []);
}
