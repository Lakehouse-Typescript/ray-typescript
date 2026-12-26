import assert from "node:assert/strict";
import { test } from "node:test";
import { aggregateBlocks, applyBlock } from "../dist/data-ops.js";
import { setWorkerModules } from "../dist/module-registry.js";

setWorkerModules({ work: new URL("./fixtures/workloads.mjs", import.meta.url).href });

for (const kind of ["flatMap", "mapBatches"]) {
  test(`${kind} appends large results in order without spreading function arguments`, async () => {
    const rows = Array.from({ length: 250_000 }, (_, index) => index);
    const input = kind === "flatMap" ? [[-1], rows, [1]] : rows;
    const result = await applyBlock(input, [{ kind, definition: { module: "work", exportName: "echo" } }]);
    assert.deepEqual(result, kind === "flatMap" ? [-1, ...rows, 1] : rows);
  });
}

test("aggregation preserves first-seen order and tracks numeric values per column across blocks", () => {
  const ops = {
    rows: { op: "count" }, total: { op: "sum", column: "x" }, avg: { op: "mean", column: "x" },
    low: { op: "min", column: "x" }, high: { op: "max", column: "x" }, other: { op: "mean", column: "y" },
  };
  assert.deepEqual(aggregateBlocks("g", ops), []);
  assert.deepEqual(aggregateBlocks("g", { g: { op: "count" } }, []), []);
  assert.deepEqual(aggregateBlocks("g", ops,
    [{ g: "b", x: 5, y: null }, { g: "a", x: "1", y: 0 }], [],
    [{ g: "b", x: null, y: 9 }, , { g: "b", x: -1 }, { g: "a" }]), [
    { g: "b", rows: 3, total: 4, avg: 2, low: -1, high: 5, other: 9 },
    { g: "a", rows: 2, total: null, avg: null, low: null, high: null, other: 0 },
  ]);
});

test("aggregation keeps special output names and numeric edge cases", () => {
  const ops = {
    ["__proto__"]: { op: "count" }, low: { op: "min", column: "x" }, high: { op: "max", column: "x" },
    total: { op: "sum", column: "x" },
  };
  assert.deepEqual(aggregateBlocks("g", ops, [{ g: 1, x: 0 }, { g: 1, x: -0 }, { g: 2, x: NaN }]), [
    { g: 1, ["__proto__"]: 2, low: -0, high: 0, total: 0 },
    { g: 2, ["__proto__"]: 1, low: NaN, high: NaN, total: NaN },
  ]);
  assert.throws(() => aggregateBlocks("g", { g: { op: "count" } }, [{ g: 1 }]), /conflicts/);
});
