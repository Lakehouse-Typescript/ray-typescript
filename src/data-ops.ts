import { mkdir, readFile, rename, rm, writeFile } from "node:fs/promises";
import { basename, dirname, join } from "node:path";
import { fileURLToPath } from "node:url";
import { InvalidArgumentError } from "./errors.js";
import { loadRegisteredExport } from "./module-registry.js";
import { numpyRows, type NumpyBatch } from "./numpy.js";
import type { ParquetColumn } from "./parquet-schema.js";
import type { WorkDefinition } from "./protocol.js";

export { parquetBlockSummary } from "./parquet-schema.js";

export type DataStep =
  | { kind: "map" | "filter" | "flatMap"; definition: WorkDefinition }
  | { kind: "mapBatches"; definition: WorkDefinition; batchSize?: number };

export type Aggregate =
  | { op: "count" }
  | { op: "sum" | "mean" | "min" | "max"; column: string };

export async function applyBlock(block: unknown[] | NumpyBatch, steps: DataStep[]): Promise<unknown[]> {
  let rows = Array.isArray(block) ? block : numpyRows(block);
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
  return Object.hasOwn(row, key) ? (row as Record<string, unknown>)[key] : undefined;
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

interface Total {
  sum: number;
  scaledSum?: number;
}

interface NumericStats extends Total {
  count: number;
  magnitude: number;
  replay?: boolean;
  min: number;
  max: number;
}

// Workers get separate copies of each block. Group and replay by the same
// value key, then return the original key from the first matching row.
function groupKey(value: unknown): unknown {
  // Encoded values always start with [". Escape literal strings that could
  // occupy that namespace while leaving ordinary scalar Map keys untouched.
  if (typeof value === "string") return value.startsWith("[") ? "[" + value : value;
  if (value === null || typeof value !== "object") return value;
  if (value instanceof Uint8Array) return JSON.stringify(["bytes", Buffer.from(value).toString("base64")]);
  if (value instanceof Date && Number.isFinite(value.getTime())) return JSON.stringify(["date", value.getTime()]);
  return compositeKey(value);
}

function compositeKey(root: object): string {
  // Number subtrees in a deterministic traversal. Repeated children cost one
  // reference each, whether they arrived as shared objects or separate copies.
  const seen = new Map<object, number>();
  const nodes = new Map<string, number>();
  function visit(value: unknown): unknown {
    if (value === null || typeof value === "string" || typeof value === "boolean") return value;
    if (typeof value === "number") return Number.isFinite(value) ? value : ["number", String(value)];
    if (typeof value === "bigint") return ["bigint", String(value)];
    if (value === undefined) return ["undefined"];
    if (typeof value !== "object") throw new InvalidArgumentError("Unsupported group key");
    const prior = seen.get(value);
    if (prior === -1) throw new InvalidArgumentError("Cyclic group key");
    if (prior !== undefined) return ["ref", prior];
    seen.set(value, -1);

    let node: unknown[];
    if (value instanceof Uint8Array) node = ["bytes", Buffer.from(value).toString("base64")];
    else if (value instanceof Date && Number.isFinite(value.getTime())) node = ["date", value.getTime()];
    else if (Array.isArray(value) || Object.getPrototypeOf(value) === Object.prototype || Object.getPrototypeOf(value) === null) {
      const fields = Object.keys(value).sort().map(name => [name, visit((value as Record<string, unknown>)[name])]);
      node = Array.isArray(value) ? ["array", value.length, fields] : ["record", fields];
    } else {
      throw new InvalidArgumentError("Expected scalar, binary, date, array or record group keys");
    }
    const encoded = JSON.stringify(node);
    const index = nodes.get(encoded) ?? nodes.size;
    nodes.set(encoded, index);
    seen.set(value, index);
    return ["ref", index];
  }
  visit(root);
  return JSON.stringify(["key", ...nodes.keys()]);
}

type Groups = Map<unknown, { value: unknown; count: number; stats: NumericStats[] }>;
type Replay = Map<unknown, { column: string; index: number; total: Total }[]>;
type Aggregations = Record<string, Aggregate>;

function add(total: Total, cell: number): void {
  const previous = total.sum;
  total.sum += cell;
  if (!Number.isFinite(total.sum)) {
    // Preserve the ordinary sum, including its Infinity/NaN semantics.
    total.scaledSum = (total.scaledSum ?? previous / meanScale) + cell / meanScale;
  }
}

function columnsOf(aggregations: Aggregations): string[] {
  const columns = new Set<string>();
  for (const aggregation of Object.values(aggregations)) {
    if (aggregation.op !== "count") columns.add(aggregation.column);
  }
  return [...columns];
}

function accumulate(groups: Groups, key: string, columns: string[], block: unknown[]): void {
  // Like Array.flat(), skip holes in sparse input blocks.
  block.forEach((row) => {
    const value = field(row, key);
    const id = groupKey(value);
    let group = groups.get(id);
    if (!group) {
      group = { value, count: 0, stats: columns.map(() => ({ count: 0, sum: 0, magnitude: 0, min: Infinity, max: -Infinity })) };
      groups.set(id, group);
    }
    group.count++;
    for (let index = 0; index < columns.length; index++) {
      const cell = field(row, columns[index]!);
      if (typeof cell !== "number") continue;
      const stats = group.stats[index]!;
      stats.count++;
      add(stats, cell);
      stats.magnitude = Number.isSafeInteger(cell) ? stats.magnitude + Math.abs(cell) : Infinity;
      stats.min = Math.min(stats.min, cell);
      stats.max = Math.max(stats.max, cell);
    }
  });
}

export function aggregateBlock(key: string, aggregations: Aggregations, block: unknown[]): Groups {
  const groups: Groups = new Map();
  accumulate(groups, key, columnsOf(aggregations), block);
  return groups;
}

// Object references give each task its own copy. Merge adjacent blocks from left to right
// so Map insertion order remains the order of first appearance in the dataset.
export function mergeGroups(first: Groups, ...others: Groups[]): Groups {
  for (const groups of others) {
    for (const [value, source] of groups) {
      const target = first.get(value);
      if (!target) {
        first.set(value, source);
        continue;
      }
      target.count += source.count;
      source.stats.forEach((right, i) => {
        if (!right.count) return;
        const left = target.stats[i]!;
        if (!left.count) {
          target.stats[i] = right;
          return;
        }
        left.count += right.count;
        left.min = Math.min(left.min, right.min);
        left.max = Math.max(left.max, right.max);
        left.magnitude += right.magnitude;
        // Reassociation is exact if every prefix fits in the safe integer range.
        if (Number.isSafeInteger(left.magnitude)) left.sum += right.sum;
        else left.replay = true;
      });
    }
  }
  return first;
}

export function orderedTotals(groups: Groups, aggregations: Aggregations): Replay {
  const sums = new Set<string>();
  for (const a of Object.values(aggregations)) {
    if (a.op === "sum" || a.op === "mean") sums.add(a.column);
  }
  const columns = columnsOf(aggregations);
  const replay: Replay = new Map();
  for (const [value, group] of groups) {
    group.stats.forEach((stats, index) => {
      const column = columns[index]!;
      if (!stats.replay || !sums.has(column)) return;
      if (!replay.has(value)) replay.set(value, []);
      replay.get(value)!.push({ column, index, total: { sum: 0 } });
    });
  }
  return replay;
}

export function hasTotals(replay: Replay): boolean { return replay.size > 0; }

// For order-sensitive sums, move only the running totals between block tasks.
export function addOrderedBlock(key: string, replay: Replay, block: unknown[]): Replay {
  block.forEach((row) => {
    const entries = replay.get(groupKey(field(row, key)));
    if (!entries) return;
    for (const { column, total } of entries) {
      const cell = field(row, column);
      if (typeof cell === "number") add(total, cell);
    }
  });
  return replay;
}

export function finishGroups(key: string, aggregations: Aggregations, groups: Groups, replay?: Replay): Record<string, unknown>[] {
  if (!groups.size) return [];
  const outputs = Object.entries(aggregations);
  if (outputs.some(([name]) => name === key)) throw new InvalidArgumentError("Aggregation name conflicts with the group key");
  const indices = new Map(columnsOf(aggregations).map((name, index) => [name, index]));
  return Array.from(groups, ([id, group]) => {
    const result: Record<string, unknown> = { [key]: group.value };
    for (const entry of replay?.get(id) ?? []) {
      const stats = group.stats[entry.index]!;
      delete stats.scaledSum;
      Object.assign(stats, entry.total);
    }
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

export function aggregateBlocks(key: string, aggregations: Aggregations, ...blocks: unknown[][]): Record<string, unknown>[] {
  const groups: Groups = new Map();
  const columns = columnsOf(aggregations);
  for (const block of blocks) accumulate(groups, key, columns, block);
  return finishGroups(key, aggregations, groups);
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
  const { asyncBufferFromFile, asyncBufferFromUrl, parquetMetadataAsync, parquetRead, parquetReadObjects, parquetSchema } =
    await import("hyparquet");
  const { compressors } = await import("hyparquet-compressors");
  const file = /^https?:\/\//.test(path)
    ? await asyncBufferFromUrl({ url: path })
    : await asyncBufferFromFile(path.startsWith("file:") ? fileURLToPath(path) : path);
  const metadata = await parquetMetadataAsync(file);
  // Only annotated string columns are text. Arbitrary bytes can collapse to the same replacement character.
  const options = { file, metadata, compressors, utf8: false, ...(columns ? { columns } : {}) };
  if (!metadata.schema.some(field => field.name === "__proto__") || (columns && !columns.includes("__proto__"))) {
    return await parquetReadObjects(options) as Record<string, unknown>[];
  }
  // Build own properties for this column instead of assigning to the inherited setter.
  const names = columns ?? parquetSchema(metadata).children.map(child => child.element.name);
  let result: Record<string, unknown>[] = [];
  await parquetRead({ ...options, rowFormat: "array", onComplete(rows) {
    result = rows.map(row => Object.fromEntries(names.map((name, i) => [name, row[i]])));
  } });
  return result;
}

export async function writeJsonLinesBlock(rows: unknown[], path: string): Promise<string> {
  await mkdir(dirname(path), { recursive: true });
  await writeFile(path, rows.map((row) => JSON.stringify(row)).join("\n") + (rows.length ? "\n" : ""));
  return path;
}

function stagedPath(path: string, writeId: string): string {
  return join(dirname(path), `.${basename(path)}.${writeId}.tmp`);
}

export async function writeParquetBlock(
  rows: Record<string, unknown>[], path: string, columns: ParquetColumn[], writeId: string,
): Promise<void> {
  const { parquetWriteFile } = await import("hyparquet-writer");
  await mkdir(dirname(path), { recursive: true });
  const columnData = columns.map(column => {
    const data = rows.map(row => field(row, column.name) ?? null);
    // The writer's dictionary uses Map keys, which equate positive and negative zero.
    const signedZero = (column.type === "DOUBLE" || column.type === "FLOAT") && data.some(value => Object.is(value, -0));
    return { ...column, data, ...(signedZero ? { encoding: "PLAIN" as const } : {}) };
  });
  parquetWriteFile({ filename: stagedPath(path, writeId), columnData });
}

// Publish on a worker with access to the shared filesystem, after every block has encoded.
export async function finishParquetWrite(paths: string[], writeId: string, publish: boolean): Promise<void> {
  let published = 0;
  try {
    if (publish) {
      for (const path of paths) {
        await rename(stagedPath(path, writeId), path);
        published++;
      }
    }
  } finally {
    for (const path of paths.slice(published)) await rm(stagedPath(path, writeId), { force: true });
  }
}
