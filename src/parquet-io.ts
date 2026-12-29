import { open } from "node:fs/promises";
import { fileURLToPath } from "node:url";
import { readParquet, readParquetLayout, type RangeFile } from "parquet-typescript";
import { variantDecode, variantValue } from "parquet-typescript/internal";

type Row = Record<string, unknown>;

async function remoteFile(url: string): Promise<RangeFile | Uint8Array> {
  // A one-byte probe also works on object stores with GET-only signed URLs.
  async function request(start: number, end: number, signal?: AbortSignal) {
    const response = await fetch(url, {
      headers: { Range: `bytes=${start}-${end}`, "Accept-Encoding": "identity" },
      ...(signal ? { signal } : {}),
    });
    if (!response.ok) {
      await response.body?.cancel();
      throw new Error(`Parquet read returned HTTP ${response.status}`);
    }
    const bytes = new Uint8Array(await response.arrayBuffer());
    if (response.status === 200) return { bytes, size: bytes.length, whole: true };
    const range = /^bytes (\d+)-(\d+)\/(\d+)$/i.exec(response.headers.get("content-range") ?? "");
    const size = Number(range?.[3]);
    if (response.status !== 206 || !range || Number(range[1]) !== start || Number(range[2]) !== end ||
        !Number.isSafeInteger(size) || size <= end || bytes.length !== end - start + 1) {
      throw new Error("Invalid Parquet byte range response");
    }
    return { bytes, size, whole: false };
  }
  const probe = await request(0, 0);
  if (probe.whole) return probe.bytes;
  let cached: Uint8Array | undefined;
  return {
    size: probe.size,
    async read(offset, length, signal) {
      if (length === 0) return new Uint8Array();
      if (cached) return cached.subarray(offset, offset + length);
      const result = await request(offset, offset + length - 1, signal);
      if (result.size !== probe.size) throw new Error("Parquet file size changed during read");
      if (!result.whole) return result.bytes;
      cached = result.bytes;
      return cached.subarray(offset, offset + length);
    },
  };
}

async function decode(file: RangeFile | Uint8Array, columns?: string[]): Promise<Row[]> {
  const { tree } = await readParquetLayout(file);
  const rows = await readParquet(file, columns ? { columns } : {});
  for (const { element } of tree.children) {
    const { name, logical_type: logical, converted_type: converted } = element;
    if (columns && !columns.includes(name)) continue;
    let convert: (value: unknown) => unknown;
    if (logical?.type === "TIMESTAMP" || converted === "TIMESTAMP_MILLIS" || converted === "TIMESTAMP_MICROS") {
      const scale = logical?.type === "TIMESTAMP" && logical.unit === "NANOS" ? 1000000n : 1000n;
      convert = value => {
        const ticks = BigInt(value as bigint);
        return new Date(Number(ticks / scale - (ticks % scale < 0n ? 1n : 0n)));
      };
    } else if (logical?.type === "DATE" || converted === "DATE") {
      convert = value => new Date(Number(value) * 86400000);
    } else if (logical?.type === "JSON" || converted === "JSON") {
      convert = value => JSON.parse(String(value));
    } else if (logical?.type === "VARIANT") {
      convert = value => variantDecode.decodeVariant(variantValue.variantBytes(value));
    } else continue;
    for (const row of rows) if (Object.hasOwn(row, name) && row[name] != null) row[name] = convert(row[name]);
  }
  return rows;
}

export async function readBlock(path: string, columns?: string[]): Promise<Row[]> {
  if (/^https?:\/\//.test(path)) return decode(await remoteFile(path), columns);
  const handle = await open(path.startsWith("file:") ? fileURLToPath(path) : path, "r");
  try {
    const { size } = await handle.stat();
    return await decode({
      size,
      async read(offset, length) {
        const bytes = new Uint8Array(length);
        let done = 0;
        while (done < length) {
          const { bytesRead } = await handle.read(bytes, done, length - done, offset + done);
          if (!bytesRead) throw new Error("Unexpected end of Parquet file");
          done += bytesRead;
        }
        return bytes;
      },
    }, columns);
  } finally {
    await handle.close();
  }
}
