import assert from "node:assert/strict";
import { test } from "node:test";
import { startHead, startWorker, init } from "../dist/index.js";
import { fromItems } from "../dist/data.js";
import { aggregateBlock, aggregateBlocks, mergeGroups, orderedTotals } from "../dist/data-ops.js";

const metrics = {
  rows: { op: "count" }, total: { op: "sum", column: "x" },
  avg: { op: "mean", column: "x" }, min: { op: "min", column: "x" },
  max: { op: "max", column: "x" }, yavg: { op: "mean", column: "y" },
  ["__proto__"]: { op: "count" },
};

test("per-block summaries keep only group keys and statistics and combine unequal group sizes", () => {
  const block = Array.from({ length: 1000 }, (_, x) => ({ g: x % 2, x, payload: "discard" }));
  const partial = aggregateBlock("g", metrics, block);
  assert.equal(partial.size, 2);
  assert.equal(partial.get(0).count, 500);
  assert.equal(JSON.stringify([...partial]).includes("discard"), false);
  const groups = mergeGroups(partial, aggregateBlock("g", metrics, [{ g: 0, x: 3 }]));
  assert.equal(orderedTotals(groups, metrics).size, 0);
  assert.equal(groups.get(0).count, 501);
});

test("two nodes compute partials and merge adjacent blocks without collecting source blocks", async () => {
  const head = await startHead({ nodeId: "local", numCpus: 1 });
  let worker;
  try {
    worker = await startWorker({ headAddress: head.address, token: head.token, nodeId: "peer", numCpus: 1 });
    const ray = head.runtime;
    const rows = Array.from({ length: 540 }, (_, i) => ({
      g: ["b", "a", null, NaN, "c"][i % 5], x: i % 7 ? i : null, y: i % 3 ? 4 : "skip",
    }));
    const grouped = fromItems(ray, rows, { parallelism: 9 }).aggregateBy("g", metrics);
    assert.deepEqual(await grouped.takeAll(), aggregateBlocks("g", metrics, rows));
    const { tasks } = await ray.state();
    assert.equal(new Set(tasks.slice(0, 9).map(task => task.nodeId)).size, 2);
    assert.ok(tasks.length > 9);
    assert.deepEqual(await grouped.take(1), aggregateBlocks("g", metrics, rows).slice(0, 1));
  } finally {
    await worker?.close();
    await head.close();
  }
});

test("ordered sums preserve cancellation, overflow, NaN and sparse numeric groups", async (t) => {
  const ray = await init({ numCpus: 2 });
  t.after(() => ray.close());
  const rows = [
    { g: "a", x: 1e16 }, { g: "b", x: 1e308 }, { g: "missing" }, { g: null, x: -0 },
    { g: "a", x: -1e16 }, { g: "b", x: 1e308 }, { g: "c", x: Infinity }, { g: null, x: 0 },
    { g: "a", x: 1, y: 0.1 }, { g: "b", x: -1e308 }, { g: "c", x: -Infinity }, { g: null, x: NaN },
    { g: "a", x: "skip", y: 0.2 }, { g: "b", x: -1e308 }, { g: "c", x: null }, { g: "missing", x: null },
  ];
  const expected = aggregateBlocks("g", metrics, rows);
  for (const parallelism of [1, 3, 9]) {
    assert.deepEqual(await fromItems(ray, rows, { parallelism }).aggregateBy("g", metrics).takeAll(), expected);
  }
  assert.deepEqual(await fromItems(ray, []).aggregateBy("g", metrics).takeAll(), []);
  assert.deepEqual(await fromItems(ray, rows).limit(0).repartition(4).aggregateBy("g", metrics).takeAll(), []);
});
