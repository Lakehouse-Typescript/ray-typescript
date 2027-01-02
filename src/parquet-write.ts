import type { SchemaElement } from "parquet-typescript/format";
import { encodeVariant } from "parquet-typescript/variant";
import { encodeParquetColumns } from "parquet-typescript/write";
import { InvalidArgumentError } from "./errors.js";
import type { BasicType, ParquetColumn } from "./parquet-schema.js";

type Element = SchemaElement;

// Physical annotations keep JSON and half-precision values recognizable to other Parquet readers.
function schema({ name, type, nullable }: ParquetColumn): Element[] {
  const base = { name, repetition_type: nullable ? "OPTIONAL" as const : "REQUIRED" as const };
  switch (type) {
    case "BOOLEAN": case "INT32": case "INT64": case "FLOAT": case "DOUBLE": case "BYTE_ARRAY":
      return [{ ...base, type }];
    case "STRING": case "JSON":
      return [{ ...base, type: "BYTE_ARRAY", logical_type: { type }, converted_type: type === "STRING" ? "UTF8" : "JSON" }];
    case "TIMESTAMP":
      return [{ ...base, type: "INT64", converted_type: "TIMESTAMP_MICROS",
        logical_type: { type, unit: "MICROS", isAdjustedToUTC: true } }];
    case "UUID": case "FLOAT16":
      return [{ ...base, type: "FIXED_LEN_BYTE_ARRAY", type_length: type === "UUID" ? 16 : 2, logical_type: { type } }];
    case "GEOMETRY": case "GEOGRAPHY":
      return [{ ...base, type: "BYTE_ARRAY", logical_type: { type } }];
    case "VARIANT":
      return [{ ...base, num_children: 2, logical_type: { type, specification_version: 1 } },
        { name: "metadata", type: "BYTE_ARRAY", repetition_type: "REQUIRED" },
        { name: "value", type: "BYTE_ARRAY", repetition_type: "REQUIRED" }];
    case "FILE":
      return [{ ...base, num_children: fileFields.length, logical_type: { type } },
        ...fileFields.flatMap(([name, type]) => schema({ name, type, nullable: true }))];
    default:
      throw new InvalidArgumentError(`Unknown Parquet type for ${name}`);
  }
}

const fileFields = [
  ["uri", "STRING"], ["offset", "INT64"], ["size", "INT64"],
  ["content_type", "STRING"], ["checksum", "STRING"], ["inline", "BYTE_ARRAY"],
] as const;

function half(value: number): Uint8Array {
  // Round once at the target precision, including subnormals and ties to even.
  const x = Math.abs(value);
  let bits: number;
  if (Number.isNaN(x)) bits = 0x7e00;
  else if (x >= 65520) bits = 0x7c00;
  else {
    const exponent = Math.max(-14, Math.floor(Math.log2(x)));
    const fraction = x * 2 ** (10 - exponent);
    const lower = Math.floor(fraction);
    const roundUp = fraction - lower > 0.5 || (fraction - lower === 0.5 && lower % 2 === 1);
    bits = (exponent + 14) * 1024 + lower + Number(roundUp);
  }
  if (value < 0 || Object.is(value, -0)) bits |= 0x8000;
  return Uint8Array.of(bits, bits >>> 8);
}

function encode(value: unknown, type: BasicType, name: string): unknown {
  if (value == null) return null;
  switch (type) {
    case "INT32":
      if (typeof value === "number" && (value | 0) === value) return value;
      break;
    case "INT64":
      if (typeof value === "bigint" || (typeof value === "number" && Number.isSafeInteger(value))) {
        const integer = BigInt(value);
        if (BigInt.asIntN(64, integer) === integer) return integer;
      }
      break;
    case "BOOLEAN": if (typeof value === "boolean") return value; break;
    case "DOUBLE": case "FLOAT": if (typeof value === "number") return value; break;
    case "FLOAT16": if (typeof value === "number") return half(value); break;
    case "STRING": if (typeof value === "string") return Buffer.from(value); break;
    case "JSON": return Buffer.from(JSON.stringify(value));
    case "BYTE_ARRAY": case "GEOMETRY": case "GEOGRAPHY":
      if (value instanceof Uint8Array) return value;
      break;
    case "TIMESTAMP": {
      const ms = value instanceof Date ? value.valueOf() : value;
      if (typeof ms === "number" && Number.isSafeInteger(ms) && Math.abs(ms) <= 8640000000000000) return BigInt(ms) * 1000n;
      break;
    }
    case "UUID":
      if (value instanceof Uint8Array && value.length === 16) return value;
      if (typeof value === "string" && /^[\da-f]{8}-(?:[\da-f]{4}-){3}[\da-f]{12}$/i.test(value)) {
        return Buffer.from(value.replaceAll("-", ""), "hex");
      }
      break;
    case "VARIANT": return encodeVariant(value as Parameters<typeof encodeVariant>[0]);
    case "FILE":
      if (typeof value === "object") {
        return Object.fromEntries(fileFields.map(([key, child]) =>
          [key, encode((value as Record<string, unknown>)[key], child, key)]));
      }
  }
  throw new InvalidArgumentError(`Invalid ${type} value for Parquet column ${name}`);
}

export function encodeBlock(rows: Record<string, unknown>[], columns: ParquetColumn[]): Uint8Array {
  return encodeParquetColumns({
    schema: [{ name: "table", num_children: columns.length }, ...columns.flatMap(schema).map((element, i) => ({ ...element, field_id: i + 1 }))],
    columns: columns.map(({ name, type }) => ({
      name, data: rows.map(row => encode(Object.hasOwn(row, name) ? row[name] : null, type, name)),
    })),
    properties: { "write.parquet.compression-codec": "snappy" },
  }).bytes;
}
