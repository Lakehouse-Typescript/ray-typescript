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
        next.push(...batch);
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
          next.push(...value);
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
    const comparison = left === right ? 0
      : left === null || left === undefined ? -1
      : right === null || right === undefined ? 1
      : left < right ? -1 : 1;
    return descending ? -comparison : comparison;
  });
}

export function aggregateBlocks(key: string, aggregations: Record<string, Aggregate>, ...blocks: unknown[][]): Record<string, unknown>[] {
  const groups = new Map<unknown, unknown[]>();
  for (const row of blocks.flat()) {
    const value = field(row, key);
    const rows = groups.get(value) ?? [];
    rows.push(row);
    groups.set(value, rows);
  }
  return [...groups].map(([group, rows]) => {
    const result: Record<string, unknown> = { [key]: group };
    for (const [name, aggregation] of Object.entries(aggregations)) {
      if (name === key) throw new InvalidArgumentError("Aggregation name conflicts with the group key");
      if (aggregation.op === "count") { result[name] = rows.length; continue; }
      const values = rows.map((row) => field(row, aggregation.column)).filter((value): value is number => typeof value === "number");
      if (!values.length) { result[name] = null; continue; }
      if (aggregation.op === "min") result[name] = values.reduce((a, b) => Math.min(a, b));
      else if (aggregation.op === "max") result[name] = values.reduce((a, b) => Math.max(a, b));
      else {
        const sum = values.reduce((a, b) => a + b, 0);
        result[name] = aggregation.op === "mean" ? sum / values.length : sum;
      }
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

export function parseCsv(text: string): string[][] {
  const rows: string[][] = [];
  let row: string[] = [];
  let cell = "";
  let quoted = false;
  for (let index = 0; index < text.length; index++) {
    const char = text[index]!;
    if (quoted) {
      if (char === '"' && text[index + 1] === '"') { cell += '"'; index++; }
      else if (char === '"') quoted = false;
      else cell += char;
    } else if (char === '"' && cell === "") quoted = true;
    else if (char === ",") { row.push(cell); cell = ""; }
    else if (char === "\n" || char === "\r") {
      if (char === "\r" && text[index + 1] === "\n") index++;
      row.push(cell); rows.push(row); row = []; cell = "";
    } else cell += char;
  }
  if (quoted) throw new InvalidArgumentError("Unclosed CSV field");
  if (cell || row.length) { row.push(cell); rows.push(row); }
  return rows;
}

export async function readCsvBlock(path: string): Promise<Record<string, string>[]> {
  const [header, ...rows] = parseCsv((await readText(path)).replace(/^\uFEFF/, ""));
  if (!header) return [];
  return rows.map((row) => Object.fromEntries(header.map((name, index) => [name, row[index] ?? ""])));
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
