import { InvalidArgumentError } from "./errors.js";

export type BasicType = "BOOLEAN" | "INT32" | "INT64" | "FLOAT" | "DOUBLE" | "BYTE_ARRAY" | "STRING"
  | "JSON" | "TIMESTAMP" | "UUID" | "FLOAT16" | "GEOMETRY" | "GEOGRAPHY" | "VARIANT" | "FILE";

type Columns = Map<string, { type: BasicType | undefined; present: number }>;

export interface ParquetBlockSummary {
  length: number;
  columns: Columns;
}

export interface ParquetColumn {
  name: string;
  type: BasicType;
  nullable: boolean;
}

function infer(value: unknown): BasicType | undefined {
  if (value == null) return undefined;
  if (typeof value === "number") {
    // DOUBLE preserves all JavaScript numbers, including signed zero and epoch milliseconds.
    return Number.isInteger(value) && value >= -2147483648 && value <= 2147483647 && !Object.is(value, -0)
      ? "INT32" : "DOUBLE";
  }
  if (typeof value === "bigint") return "INT64";
  if (typeof value === "boolean") return "BOOLEAN";
  if (typeof value === "string") return "STRING";
  if (value instanceof Date) return "TIMESTAMP";
  if (value instanceof Uint8Array) return "BYTE_ARRAY";
  return "JSON";
}

function merge(columns: Columns, name: string, type: BasicType | undefined, present: number): void {
  const column = columns.get(name);
  if (!column) {
    columns.set(name, { type, present });
    return;
  }
  column.present += present;
  if (!type || column.type === type) return;
  if (!column.type) column.type = type;
  else if ((column.type === "INT32" && type === "DOUBLE") || (column.type === "DOUBLE" && type === "INT32")) {
    column.type = "DOUBLE";
  } else {
    throw new InvalidArgumentError(`Parquet column ${name} mixes ${column.type} and ${type}`);
  }
}

// Scan on the worker. Only field names, types and counts travel back to the driver.
export function parquetBlockSummary(rows: unknown[], types: Map<string, BasicType>): ParquetBlockSummary {
  const columns: Columns = new Map();
  for (const row of rows) {
    if (!row || typeof row !== "object") throw new InvalidArgumentError("Expected object rows for Parquet");
    for (const [name, value] of Object.entries(row)) {
      merge(columns, name, types.get(name) ?? infer(value), value == null ? 0 : 1);
    }
  }
  return { length: rows.length, columns };
}

export function parquetColumns(blocks: ParquetBlockSummary[], types: Map<string, BasicType>): ParquetColumn[] {
  const columns: Columns = new Map();
  let length = 0;
  for (const block of blocks) {
    length += block.length;
    for (const [name, { type, present }] of block.columns) merge(columns, name, type, present);
  }
  if (length && !columns.size) throw new InvalidArgumentError("Cannot write an empty Parquet block without a schema");
  return Array.from(columns, ([name, { type, present }]) => ({
    name, type: type ?? "BYTE_ARRAY", nullable: types.has(name) || present < length,
  }));
}
