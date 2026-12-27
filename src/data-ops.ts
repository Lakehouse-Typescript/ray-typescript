import { mkdir, readFile, writeFile } from "node:fs/promises";
import { dirname } from "node:path";
import { fileURLToPath } from "node:url";
import type { BasicType } from "hyparquet-writer";
import { InvalidArgumentError } from "./errors.js";
import { loadRegisteredExport } from "./module-registry.js";
import type { WorkDefinition } from "./protocol.js";

export type DataStep =
  | { kind: "map" | "filter" | "flatMap"; definition: WorkDefinition }
  | { kind: "mapBatches"; definition: WorkDefinition; batchSize?: number };

export type Aggregate =
  | { op: "count" }
  | { op: "sum" | "mean" | "min" | "max"; column: string };

export async function applyBlock(block: unknown[], steps: DataStep[]): Promise<unknown[]> {
  let rows = block;
  for (const step of steps) {
    const fn = await loadRegisteredExport(step.definition);
    if (step.kind === "mapBatches") {
      const size = step.batchSize ?? Math.max(1, rows.length);
      const next: unknown[] = [];
      for (let index = 0; index < rows.length; index += size) {
        const batch = await Reflect.apply(fn, undefined, [rows.slice(index, index + size)]) as unknown;
        if (!Array.isArray(batch)) throw new InvalidArgumentError("mapBatches must return an array");
        for (const item of batch) next.push(item);
      }
      rows = next;
    } else {
      const next: unknown[] = [];
      for (const row of rows) {
        const value = await Reflect.apply(fn, undefined, [row]) as unknown;
        if (step.kind === "map") next.push(value);
        else if (step.kind === "filter") { if (value) next.push(row); }
        else {
          if (!Array.isArray(value)) throw new InvalidArgumentError("flatMap must return an array");
          for (const item of value) next.push(item);
        }
      }
      rows = next;
    }
  }
  return rows;
}

export function blockLength(block: unknown[]): number { return block.length; }
export function sliceBlock(block: unknown[], start: number, end: number): unknown[] { return block.slice(start, end); }
export function concatBlocks(...blocks: unknown[][]): unknown[] { return blocks.flat(); }

function field(row: unknown, key: string): unknown {
  if (!row || typeof row !== "object") throw new InvalidArgumentError("Expected object rows");
  return (row as Record<string, unknown>)[key];
}

export function sortBlocks(key: string, descending: boolean, ...blocks: unknown[][]): unknown[] {
  return blocks.flat().sort((a, b) => {
    const left = field(a, key);
    const right = field(b, key);
    // Missing keys compare equal. NaNs sort after all other numbers.
    const comparison = left === right ? 0
      : left == null ? (right == null ? 0 : -1)
      : right == null ? 1
      : Number.isNaN(left) ? (Number.isNaN(right) ? 0 : 1)
      : Number.isNaN(right) ? -1
      : left < right ? -1 : left > right ? 1 : 0;
    return descending ? -comparison : comparison;
  });
}

// A power of two leaves room for every element of a JS array without
// rounding normal inputs when we need to recover an overflowing mean.
const meanScale = 2 ** 32;

interface NumericStats {
  count: number;
  sum: number;
  scaledSum?: number;
  min: number;
  max: number;
}

export function aggregateBlocks(key: string, aggregations: Record<string, Aggregate>, ...blocks: unknown[][]): Record<string, unknown>[] {
  const outputs = Object.entries(aggregations);

  // Share a single pass over each input column across all requested statistics.
  const indices = new Map<string, number>();
  for (const [, aggregation] of outputs) {
    if (aggregation.op !== "count" && !indices.has(aggregation.column)) indices.set(aggregation.column, indices.size);
  }
  const columns = [...indices.keys()];
  const groups = new Map<unknown, { count: number; stats: NumericStats[] }>();
  for (const block of blocks) {
    // Like Array.flat(), skip holes in sparse input blocks.
    block.forEach((row) => {
      const value = field(row, key);
      let group = groups.get(value);
      if (!group) {
        group = { count: 0, stats: columns.map(() => ({ count: 0, sum: 0, min: Infinity, max: -Infinity })) };
        groups.set(value, group);
      }
      group.count++;
      for (let index = 0; index < columns.length; index++) {
        const cell = field(row, columns[index]!);
        if (typeof cell !== "number") continue;
        const stats = group.stats[index]!;
        stats.count++;
        const previous = stats.sum;
        stats.sum += cell;
        if (!Number.isFinite(stats.sum)) {
          // Preserve the ordinary sum, including its Infinity/NaN semantics.
          stats.scaledSum = (stats.scaledSum ?? previous / meanScale) + cell / meanScale;
        }
        stats.min = Math.min(stats.min, cell);
        stats.max = Math.max(stats.max, cell);
      }
    });
  }

  if (!groups.size) return [];
  if (outputs.some(([name]) => name === key)) throw new InvalidArgumentError("Aggregation name conflicts with the group key");
  return Array.from(groups, ([value, group]) => {
    const result: Record<string, unknown> = { [key]: value };
    for (const [name, aggregation] of outputs) {
      let output: number | null = group.count;
      if (aggregation.op !== "count") {
        const stats = group.stats[indices.get(aggregation.column)!]!;
        if (!stats.count) output = null;
        else if (aggregation.op !== "mean") output = stats[aggregation.op];
        else output = stats.scaledSum === undefined
          ? stats.sum / stats.count
          : (stats.scaledSum / stats.count) * meanScale;
      }
      Object.defineProperty(result, name, { value: output, enumerable: true, writable: true, configurable: true });
    }
    return result;
  });
}

async function readText(path: string): Promise<string> {
  if (/^https?:\/\//.test(path)) {
    const response = await fetch(path);
    if (!response.ok) throw new Error(`Read failed with HTTP ${response.status}`);
    return response.text();
  }
  return readFile(path.startsWith("file:") ? new URL(path) : path, "utf8");
}

export async function readJsonLinesBlock(path: string): Promise<unknown[]> {
  const text = await readText(path);
  return text.replace(/^\uFEFF/, "").split(/\r?\n/).filter((line) => line.trim()).map((line) => JSON.parse(line) as unknown);
}

function scanCsv(text: string, emit: (row: string[]) => void): void {
  let row: string[] = [];
  let start = 0;
  let rowStart = 0;
  let cell = "";
  let quoted = false;
  for (let index = 0; index < text.length; index++) {
    const char = text[index];
    // Copy contiguous spans, including commas and line breaks inside quotes.
    if (char === '"') {
      if (quoted) {
        cell += text.slice(start, index);
        if (text[index + 1] === '"') { cell += '"'; index++; }
        else quoted = false;
        start = index + 1;
      } else if (index === start && !cell) {
        quoted = true;
        start = index + 1;
      }
    } else if (!quoted && (char === "," || char === "\n" || char === "\r")) {
      row.push(cell + text.slice(start, index));
      cell = "";
      if (char !== ",") {
        if (char === "\r" && text[index + 1] === "\n") index++;
        emit(row);
        row = [];
        rowStart = index + 1;
      }
      start = index + 1;
    }
  }
  if (quoted) throw new InvalidArgumentError("Unclosed CSV field");
  if (rowStart < text.length) { row.push(cell + text.slice(start)); emit(row); }
}

export function parseCsv(text: string): string[][] {
  const rows: string[][] = [];
  scanCsv(text, (row) => rows.push(row));
  return rows;
}

export async function readCsvBlock(path: string): Promise<Record<string, string>[]> {
  let header: string[] | undefined;
  const rows: Record<string, string>[] = [];
  scanCsv((await readText(path)).replace(/^\uFEFF/, ""), (row) => {
    if (!header) header = row;
    else rows.push(Object.fromEntries(header.map((name, index) => [name, row[index] ?? ""])));
  });
  return rows;
}

export async function readParquetBlock(path: string, columns?: string[]): Promise<Record<string, unknown>[]> {
  const { asyncBufferFromFile, asyncBufferFromUrl, parquetReadObjects } = await import("hyparquet");
  const { compressors } = await import("hyparquet-compressors");
  const file = /^https?:\/\//.test(path)
    ? await asyncBufferFromUrl({ url: path })
    : await asyncBufferFromFile(path.startsWith("file:") ? fileURLToPath(path) : path);
  return await parquetReadObjects({ file, compressors, ...(columns ? { columns } : {}) }) as Record<string, unknown>[];
}

export async function writeJsonLinesBlock(rows: unknown[], path: string): Promise<string> {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, rows.map((row) => JSON.stringify(row)).join("\n") + (rows.length ? "\n" : ""));
  return path;
}

export async function writeParquetBlock(
  rows: Record<string, unknown>[], path: string, types: Record<string, BasicType> = {},
): Promise<string> {
  const { parquetWriteFile } = await import("hyparquet-writer");
  await mkdir(dirname(path), { recursive: true });
  const keys = [...new Set(rows.flatMap((row) => Object.keys(row)))];
  if (!keys.length) throw new InvalidArgumentError("Cannot write an empty Parquet block without a schema");
  const columnData = keys.map((name) => ({
    name, data: rows.map((row) => row[name] ?? null),
    ...(types[name] ? { type: types[name] } : {}),
  }));
  parquetWriteFile({ filename: path, columnData });
  return path;
}
