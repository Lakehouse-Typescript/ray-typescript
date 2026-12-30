import assert from "node:assert/strict";
import { test } from "node:test";
import { aggregateBlocks, applyBlock, parseCsv, sortBlocks } from "../dist/workers/data-ops.js";
import { setWorkerModules } from "../dist/runtime/module-registry.js";

setWorkerModules({ work: new URL("./fixtures/workloads.mjs", import.meta.url).href });

test("CSV retains a final quoted empty row and distinguishes it from a trailing line break", () => {
  assert.deepEqual(parseCsv(""), []);
  assert.deepEqual(parseCsv('""'), [[""]]);
  assert.deepEqual(parseCsv('name\r\n""'), [["name"], [""]]);
  assert.deepEqual(parseCsv('name\r\n""\r\n'), [["name"], [""]]);
  assert.deepEqual(parseCsv('a,"two\r\nlines","a ""quote""",\n,,'), [
    ["a", "two\r\nlines", 'a "quote"', ""], ["", "", ""],
  ]);
  assert.throws(() => parseCsv('"unfinished'), /Unclosed CSV field/);
});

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

test("sort keeps missing and NaN keys stable and orders numbers between them", () => {
  const rows = [2, NaN, 1, null, undefined, NaN, Infinity, -Infinity].map((x, i) => ({ x, i }));
  const order = (desc) => sortBlocks("x", desc, rows.slice(0, 3), rows.slice(3)).map((row) => row.i);
  assert.deepEqual(order(false), [3, 4, 7, 2, 0, 6, 1, 5]);
  assert.deepEqual(order(true), [1, 5, 6, 0, 2, 7, 3, 4]);
});

test("an overflowing sum does not invalidate a finite group mean", () => {
  const ops = { mean: { op: "mean", column: "x" }, total: { op: "sum", column: "x" } };
  const rows = (x) => [{ g: 1, x }, { g: 1, x }];
  assert.equal(aggregateBlocks("g", ops, rows(1e308))[0].mean, 1e308);
  assert.equal(aggregateBlocks("g", ops, rows(Number.MAX_VALUE))[0].mean, Number.MAX_VALUE);
  assert.deepEqual(aggregateBlocks("g", ops, rows(1e308), rows(-1e308)), [{ g: 1, mean: 0, total: Infinity }]);
  assert.equal(aggregateBlocks("g", ops, rows(Infinity))[0].mean, Infinity);
  assert.ok(Number.isNaN(aggregateBlocks("g", ops, rows(Infinity), rows(-Infinity))[0].mean));
});
