import assert from "node:assert/strict";
import { test } from "node:test";
import { deserialize, serialize } from "node:v8";
import { runInNewContext } from "node:vm";
import { decode, encode, prepareValue } from "../dist/codec.js";
import { init, InvalidArgumentError, ObjectRef } from "../dist/index.js";

test("tagged records and cross-realm collections preserve a single nested reference", async () => {
  const ref = new ObjectRef("item", "cluster");
  const row = { [Symbol.toStringTag]: "Row", ref };
  const map = runInNewContext("new Map([[ref, new Set([ref, row])]])", { ref, row });
  const { data, accepted } = prepareValue({ row, map }, "cluster");
  assert.equal((await accepted).length, 1);
  const copy = decode(data);
  assert.ok(copy.row.ref instanceof ObjectRef);
  assert.equal(copy.row.ref.id, "item");
  assert.equal(copy.map.size, 1);
  const [first, second] = copy.map.get(copy.row.ref);
  assert.equal(first, copy.row.ref);
  assert.equal(second, copy.row);
  for (const value of [row, map]) {
    assert.throws(() => prepareValue(value, "other"), /belongs to another cluster/);
  }
});

test("error causes share the rest of the graph, with or without nested references", () => {
  for (const ref of [undefined, new ObjectRef("item", "cluster")]) {
    const row = { ref };
    const error = new TypeError("bad row", { cause: row });
    row.error = error;
    const copy = decode(encode({ row, error }));
    assert.equal(copy.error.cause, copy.row);
    assert.equal(copy.row.error, copy.error);
    assert.ok(copy.error instanceof TypeError);
    assert.equal(copy.error.message, error.message);
    assert.equal(copy.error.stack, error.stack);
    assert.equal(error.cause, row);
    if (ref) {
      assert.ok(copy.row.ref instanceof ObjectRef);
      assert.throws(() => prepareValue(error, "other"), /belongs to another cluster/);
    }
  }
});

test("error snapshots skip message accessors and report unreadable stacks", () => {
  const error = new Error("original", { cause: { value: 1 } });
  error.stack = "fixed";
  Object.defineProperty(error, "message", { get() { throw new Error("unexpected read"); } });
  assert.deepEqual(decode(encode(error)), deserialize(serialize(error)));
  Object.defineProperty(error, "stack", { get() { throw new Error("unreadable stack"); } });
  assert.throws(() => encode(error), InvalidArgumentError);
});

test("worker round trips retain references shared by error causes and map keys", async (t) => {
  const ray = await init({ modules: { work: new URL("./fixtures/workloads.mjs", import.meta.url) } });
  t.after(() => ray.close());
  const ref = ray.put(42);
  const error = new RangeError("invalid", { cause: ref });
  const input = new Map([[ref, error]]);
  const task = ray.task("work", "echo").remote(input);
  input.clear();
  const result = await ray.get(task);
  const [key] = result.keys();
  assert.ok(result.get(key) instanceof RangeError);
  assert.equal(result.get(key).cause, key);
  assert.equal(await ray.get(key), 42);
});

test("snapshots retain sparse arrays, special keys, getter values and aliases", () => {
  for (const ref of [undefined, new ObjectRef("item", "cluster")]) {
    let reads = 0;
    const row = { get value() { return ++reads; }, ["__proto__"]: { ref }, constructor: 5 };
    const items = new Array(6);
    items[1] = row;
    items[3] = items;
    items.extra = row;
    Object.defineProperty(items, "__proto__", { value: row, enumerable: true });
    const data = encode(items);
    row.constructor = 42;
    const copy = decode(data);
    assert.equal(reads, 1);
    assert.equal(copy.length, 6);
    assert.equal(0 in copy, false);
    assert.equal(copy[3], copy);
    assert.equal(copy.extra, copy[1]);
    assert.equal(copy.__proto__, copy[1]);
    assert.equal(Object.getPrototypeOf(copy), Array.prototype);
    assert.equal(Object.getPrototypeOf(copy[1]), Object.prototype);
    assert.ok(Object.hasOwn(copy[1], "__proto__"));
    assert.equal(copy[1].constructor, 5);
    assert.equal(copy[1].value, 1);
    if (ref) assert.ok(copy[1].__proto__.ref instanceof ObjectRef);
  }
});

test("reference-free payloads keep the V8 envelope and return independent snapshots", () => {
  const row = { value: 3n, data: Buffer.from("abc"), date: new Date(0), pattern: /hi/gi };
  const original = { row, map: new Map([[row, new Set([row])]]) };
  const data = encode(original);
  assert.deepEqual(deserialize(Buffer.from(data, "base64")), { value: original, references: [] });
  const copy = decode(data);
  assert.equal([...copy.map.get(copy.row)][0], copy.row);
  copy.row.data[0] = 0;
  assert.deepEqual(decode(data), original);
  assert.throws(() => encode({ unsupported: Promise.resolve() }), InvalidArgumentError);
});

test("decoding accepts existing marker envelopes", () => {
  const marker = {};
  const encoded = serialize({ value: [marker, marker], references: [{ marker, id: "test", clusterId: "cluster" }] });
  const [a, b] = decode(encoded.toString("base64"));
  assert.ok(a instanceof ObjectRef);
  assert.equal(a, b);
});
