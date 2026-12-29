import assert from "node:assert/strict";
import { test } from "node:test";
import { init, InvalidArgumentError } from "../dist/index.js";
import { fromItems, fromNumpy } from "../dist/data.js";

async function start(t) {
  const ray = await init({ numCpus: 2, modules: { vectors: new URL("./fixtures/numpy.mjs", import.meta.url) } });
  t.after(() => ray.close());
  return ray;
}

test("typed partitions snapshot logical rows and stream independent cross-block batches", async (t) => {
  const ray = await start(t);
  const data = Float32Array.of(900, 100, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 200).subarray(1);
  const rows = fromNumpy(ray, { data, shape: [5, 2], offset: 1 }, { parallelism: 3 });
  data.fill(-1);
  const chunks = await Array.fromAsync(rows.iterNumpyBatches(3));
  assert.deepEqual(chunks, [
    { shape: [3, 2], data: Float32Array.of(1, 2, 3, 4, 5, 6) },
    { shape: [2, 2], data: Float32Array.of(7, 8, 9, 10) },
  ]);
  assert.notEqual(chunks[0].data.buffer, chunks[1].data.buffer);
  chunks[0].data.fill(42);
  const [first] = await Array.fromAsync(rows.iterNumpyBatches(Number.MAX_SAFE_INTEGER));
  assert.deepEqual(first.data, Float32Array.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10));
  assert.equal(first.data.byteLength, first.data.buffer.byteLength);
  assert.equal(await rows.count(), 5);
  assert.deepEqual(await rows.take(2), [Float32Array.of(1, 2), Float32Array.of(3, 4)]);
});

test("mapBatches runs on typed transposed rows and streams a new width and dtype", async (t) => {
  const ray = await start(t);
  const matrix = {
    data: Float32Array.of(1, 2, 3, 4, 5, 6, 7, 8, 9, 10),
    shape: [5, 2], strides: [-1, 5], offset: 4,
  };
  const rows = fromNumpy(ray, matrix, { parallelism: 2 });
  const mapped = rows.mapBatches("vectors", "embeddings", 2);
  const result = await Array.fromAsync(mapped.iterNumpyBatches(4));
  assert.deepEqual(result, [
    { shape: [4, 3], data: Float64Array.of(5, 10, -5, 4, 9, -5, 3, 8, -5, 2, 7, -5) },
    { shape: [1, 3], data: Float64Array.of(1, 6, -5) },
  ]);
  assert.deepEqual(await rows.limit(2).repartition(3).takeAll(), [Float32Array.of(5, 10), Float32Array.of(4, 9)]);
  assert.deepEqual(await rows.union(rows).count(), 10);
});

test("sliced, broadcast and empty matrices retain logical order and shape", async (t) => {
  const ray = await start(t);
  const data = Int16Array.of(1, 2, 3, 4, 5, 6);
  async function packed(shape, strides, offset = 0) {
    const rows = fromNumpy(ray, { shape, data, strides, offset }, { parallelism: 2 });
    return Array.fromAsync(rows.iterNumpyBatches(2));
  }
  assert.deepEqual(await packed([2, 2], [3, 1], 1), [{ shape: [2, 2], data: Int16Array.of(2, 3, 5, 6) }]);
  assert.deepEqual(await packed([2, 3], [0, -1], 2), [{ shape: [2, 3], data: Int16Array.of(3, 2, 1, 3, 2, 1) }]);
  assert.deepEqual(await packed([0, 2], [2, 1], 6), []);
  assert.deepEqual(await packed([3, 0], [0, 1]), [
    { shape: [2, 0], data: new Int16Array() },
    { shape: [1, 0], data: new Int16Array() },
  ]);
});

test("invalid matrix layouts fail before object storage, and worker output keeps a uniform dtype and width", async (t) => {
  const ray = await start(t);
  const matrix = { data: Float64Array.of(1, 2, 3, 4), shape: [2, 2] };
  for (const extra of [
    { shape: [2] }, { shape: [2, -1] }, { shape: [1, 1.5] }, { shape: [2, 2, 1] },
    { data: [1, 2, 3, 4] }, { data: new BigInt64Array(4) }, { offset: 1 }, { offset: NaN },
    { offset: -1 }, { strides: [2] }, { strides: [0, Infinity] }, { strides: [1, -2] },
    { shape: [0, 0], offset: 5 }, { shape: [2, 2], strides: [Number.MAX_SAFE_INTEGER, -1] },
  ]) assert.throws(() => fromNumpy(ray, { ...matrix, ...extra }), InvalidArgumentError);
  assert.throws(() => fromNumpy(ray, matrix, { parallelism: 0 }), InvalidArgumentError);
  await assert.rejects(fromNumpy(ray, matrix).iterNumpyBatches(0).next(), InvalidArgumentError);
  for (const bad of [[1, 2], Float32Array.of(1, 2), Float64Array.of(3)]) {
    const rows = fromItems(ray, [Float64Array.of(1, 2), bad]);
    await assert.rejects(Array.fromAsync(rows.iterNumpyBatches(1)), InvalidArgumentError);
  }
});

test("floating-point values and signed integer storage survive typed batches", async (t) => {
  const ray = await start(t);
  for (const data of [Float64Array.of(NaN, -0, Infinity, -Infinity), Int8Array.of(-128, -1, 0, 127), Uint32Array.of(0, 2, 4, 2 ** 32 - 1)]) {
    const dataset = fromNumpy(ray, { data, shape: [2, 2] });
    const [chunk] = await Array.fromAsync(dataset.iterNumpyBatches(2));
    assert.deepEqual(chunk.data, data);
  }
});
