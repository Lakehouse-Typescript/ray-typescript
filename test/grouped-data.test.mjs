import assert from "node:assert/strict";
import { test } from "node:test";
import { startHead, startWorker, init } from "../dist/index.js";
import { fromItems } from "../dist/data.js";
import { aggregateBlock, aggregateBlocks, mergeGroups, orderedTotals } from "../dist/workers/data-ops.js";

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

test("binary and nested keys group by value across workers and ordered sum replay", async (t) => {
  const head = await startHead({ nodeId: "local", numCpus: 1 });
  t.after(() => head.close());
  const peer = await startWorker({ headAddress: head.address, token: head.token, nodeId: "peer", numCpus: 1 });
  t.after(() => peer.close());
  const ray = head.runtime;
  const ops = { rows: { op: "count" }, sum: { op: "sum", column: "x" }, avg: { op: "mean", column: "x" } };
  const keys = [
    () => Uint8Array.of(9, 0, 1, 8).subarray(1, 3),
    () => new Date(101),
    () => ({ day: new Date(101), ids: [9007199254740993n, Uint8Array.of(255)] }),
    () => '["bytes","AAE="]',
    () => "AAE=",
    () => 101,
    () => Uint8Array.of(0, 1, 0),
  ];
  const rows = [1e16, -1e16, 1.5].flatMap(x => keys.map(make => ({ g: make(), x })));
  rows[7].g = Buffer.from([0, 1]);
  rows[9].g = { ids: rows[9].g.ids, day: rows[9].g.day };
  const expected = keys.map(make => ({ g: make(), rows: 3, sum: 1.5, avg: 0.5 }));
  for (const parallelism of [1, 3, 21]) {
    const data = fromItems(ray, rows, { parallelism });
    assert.deepEqual(await data.aggregateBy("g", ops).takeAll(), expected);
  }
});

test("nested keys distinguish types and reject unsupported values", () => {
  const ops = { n: { op: "count" } };
  const keys = [
    [], Array(1), [undefined], [null], [NaN], [Infinity], [-Infinity], [1], [1n], ["1"],
    {}, { x: undefined }, { ["__proto__"]: 1 }, { x: -0 }, ["bytes", "AAE="], Uint8Array.of(0, 1),
  ];
  const rows = keys.map(g => ({ g }));
  assert.deepEqual(aggregateBlocks("g", ops, rows, structuredClone(rows)), keys.map(g => ({ g, n: 2 })));
  const loop = {};
  loop.self = loop;
  for (const g of [loop, new Map(), new Set(), new Date(NaN)]) {
    assert.throws(() => aggregateBlocks("g", ops, [{ g }]), { code: "INVALID_ARGUMENT" });
  }
  assert.deepEqual(aggregateBlocks("constructor", ops, [{}, { constructor: undefined }]), [
    { constructor: undefined, n: 2 },
  ]);
});

test("shared subtrees match independent copies and keep compact group keys", () => {
  const leaf = { id: 123 };
  const shared = [leaf, leaf];
  let deep = leaf;
  for (let i = 0; i < 30; i++) deep = [deep, deep];
  const groups = aggregateBlock("g", { n: { op: "count" } }, [
    { g: shared }, { g: [{ id: 123 }, { id: 123 }] }, { g: deep }, { g: structuredClone(deep) },
  ]);
  assert.deepEqual([...groups.values()].map(group => group.count), [2, 2]);
  assert.ok([...groups.keys()].every(key => key.length < 4096));
});
