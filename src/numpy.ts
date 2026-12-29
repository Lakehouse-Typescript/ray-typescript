import { InvalidArgumentError } from "./errors.js";

export type NumpyRow = Float32Array | Float64Array | Int8Array | Uint8Array | Int16Array | Uint16Array | Int32Array | Uint32Array;

/** Offset and strides count elements relative to the supplied typed array. */
export interface NumpyView<T extends NumpyRow = NumpyRow> {
  readonly data: T;
  readonly shape: readonly number[];
  readonly strides?: readonly number[];
  readonly offset?: number;
}

export interface NumpyBatch<T extends NumpyRow = NumpyRow> {
  readonly data: T;
  readonly shape: readonly [number, number];
}

function numeric(value: unknown): value is NumpyRow {
  return value instanceof Float32Array || value instanceof Float64Array ||
    value instanceof Int8Array || value instanceof Uint8Array || value instanceof Int16Array ||
    value instanceof Uint16Array || value instanceof Int32Array || value instanceof Uint32Array;
}

function allocate(example: NumpyRow, elements: number): NumpyRow {
  const Type = example.constructor as new (length: number) => NumpyRow;
  return new Type(elements);
}

/** Snapshot strided views in bounded chunks. The caller serializes each chunk synchronously. */
export function* numpyBlocks(input: NumpyView, parallelism: number): Generator<NumpyBatch> {
  if (!input) throw new InvalidArgumentError("Expected a numeric matrix");
  const { data, shape, strides, offset = 0 } = input;
  if (!numeric(data) || Buffer.isBuffer(data)) throw new InvalidArgumentError("Expected a numeric typed array");
  if (!Array.isArray(shape) || shape.length !== 2 ||
      !Number.isSafeInteger(shape[0]) || !Number.isSafeInteger(shape[1]) ||
      shape[0] < 0 || shape[1] < 0 || shape[0] > 0xffffffff || !Number.isSafeInteger(shape[0] * shape[1])) {
    throw new InvalidArgumentError("Expected a rank-two matrix shape with nonnegative integer dimensions");
  }
  if (strides !== undefined && (!Array.isArray(strides) || strides.length !== 2 ||
      !Number.isSafeInteger(strides[0]) || !Number.isSafeInteger(strides[1]))) {
    throw new InvalidArgumentError("Expected two integer strides");
  }
  const rows = shape[0]!, width = shape[1]!;
  const step = strides?.[0] ?? width, lane = strides?.[1] ?? 1;
  const lastRow = (rows - 1) * step, lastColumn = (width - 1) * lane;
  if (!Number.isSafeInteger(offset) || offset < 0 || offset > data.length ||
      (rows && width && (
        offset + Math.min(0, lastRow) + Math.min(0, lastColumn) < 0 ||
        offset + Math.max(0, lastRow) + Math.max(0, lastColumn) >= data.length
      ))) throw new InvalidArgumentError("Matrix view exceeds its storage");

  const count = Math.min(rows, parallelism);
  for (let i = 0; i < count; i++) {
    const start = Math.floor(i * rows / count);
    const length = Math.floor((i + 1) * rows / count) - start;
    const first = offset + start * step;
    const size = length * width;
    if (step === width && lane === 1) {
      yield { data: data.subarray(first, first + size), shape: [length, width] };
      continue;
    }
    const block = allocate(data, size);
    for (let row = 0; row < length && width; row++) {
      const src = first + row * step;
      if (lane === 1) block.set(data.subarray(src, src + width), row * width);
      else for (let j = 0; j < width; j++) block[row * width + j] = data[src + j * lane]!;
    }
    yield { data: block, shape: [length, width] };
  }
}

export function numpyRows({ data, shape: [rows, width] }: NumpyBatch): NumpyRow[] {
  return Array.from({ length: rows }, (_, i) => data.subarray(i * width, (i + 1) * width));
}

/** Coalesce across partition boundaries, retaining only the current batch and one input partition. */
export async function* numpyBatches(source: AsyncIterable<NumpyBatch>, batchSize: number): AsyncGenerator<NumpyBatch> {
  let pieces: NumpyRow[] = [];
  let rows = 0;
  function pack(width: number): NumpyBatch {
    const first = pieces[0]!;
    const data = allocate(first, rows * width);
    let cursor = 0;
    for (const part of pieces) {
      data.set(part, cursor);
      cursor += part.length;
    }
    const result: NumpyBatch = { data, shape: [rows, width] };
    rows = 0;
    pieces = [];
    return result;
  }
  let width = 0;
  for await (const { data, shape } of source) {
    const length = shape[0];
    width = shape[1];
    let start = 0;
    while (start < length) {
      const n = Math.min(batchSize - rows, length - start);
      pieces.push(data.subarray(start * width, (start + n) * width));
      rows += n;
      start += n;
      if (rows === batchSize) yield pack(width);
    }
  }
  if (rows) yield pack(width);
}

export function packRows(rows: unknown[], previous?: NumpyRow): NumpyBatch {
  const first = previous ?? rows[0];
  if (!numeric(first) || Buffer.isBuffer(first)) throw new InvalidArgumentError("Expected rows of numeric typed arrays");
  const width = first.length;
  const data = allocate(first, rows.length * width);
  for (let i = 0; i < rows.length; i++) {
    const row = rows[i];
    if (!numeric(row) || row.constructor !== first.constructor || row.length !== width) {
      throw new InvalidArgumentError("Matrix rows must share a dtype and width");
    }
    data.set(row, i * width);
  }
  return { data, shape: [rows.length, width] };
}
