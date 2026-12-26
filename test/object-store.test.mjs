import assert from "node:assert/strict";
import { getEventListeners } from "node:events";
import { test } from "node:test";
import { Coordinator } from "../dist/coordinator.js";
import { ObjectStore } from "../dist/object-store.js";
import {
  GetTimeoutError, InvalidArgumentError, ObjectNotFoundError,
  TaskCancelledError, TaskExecutionError, UnavailableError,
} from "../dist/index.js";

test("waiting for all objects does linear work and ignores unrelated completions", async (t) => {
  const store = new ObjectStore();
  t.after(() => store.close());
  const ids = Array.from({ length: 256 }, (_, i) => String(i));
  for (const id of ids) store.create(id);
  store.create("unrelated");

  // Count lookups instead of asserting wall-clock timings in CI.
  const lookup = t.mock.method(store, "entry");
  const result = store.wait(ids, ids.length);
  const initial = lookup.mock.callCount();
  store.complete("unrelated", "YQ==");
  const unrelatedLookups = lookup.mock.callCount() - initial;

  for (const id of ids.toReversed()) store.complete(id, "YQ==");
  assert.deepEqual(await result, { ready: ids, remaining: [] });
  assert.equal(unrelatedLookups, 1);
  assert.ok(lookup.mock.callCount() <= 5 * ids.length);
});

test("overlapping waits count failures once and partition in input order", async (t) => {
  const store = new ObjectStore();
  t.after(() => store.close());
  for (const id of ["a", "b", "c", "d"]) store.create(id);
  store.complete("d", "ZA==");
  const first = store.wait(["a", "b", "c", "d"], 2);
  const second = store.wait(["c", "b", "a"], 2);
  store.fail("b", new TaskExecutionError("failed"));
  store.complete("b", "Yg==");
  assert.deepEqual(await first, { ready: ["b", "d"], remaining: ["a", "c"] });
  store.complete("a", "YQ==");
  assert.deepEqual(await second, { ready: ["b", "a"], remaining: ["c"] });
  assert.deepEqual(await store.wait(["d", "c", "b", "a"], 2), { ready: ["d", "b"], remaining: ["c", "a"] });
  await assert.rejects(store.wait(["d", "missing"], 1), ObjectNotFoundError);
  await assert.rejects(store.wait(["d", "d"], 1), InvalidArgumentError);
  assert.equal(store.listeners.size, 0);
});

test("a failed batch get detaches from all unfinished objects without cancelling them", async (t) => {
  const head = new Coordinator({ token: "test" });
  t.after(() => head.close());
  const store = head.store;
  for (const id of ["late", "bad"]) store.create(id);
  const get = (ids) => head.dispatch("object.getMany", { ids });
  const result = get(["late", "bad", "late"]);
  store.fail("bad", new TaskExecutionError("failed"));
  await assert.rejects(result, TaskExecutionError);
  assert.equal(store.listeners.size, 0);
  await assert.rejects(get(["late", "bad"]), TaskExecutionError);
  await assert.rejects(get(["late", "missing"]), ObjectNotFoundError);
  await assert.rejects(store.getMany(["late", "bad"], 0), GetTimeoutError);
  await assert.rejects(store.getMany(["bad", "late"], 0), TaskExecutionError);
  assert.equal(store.listeners.size, 0);
  store.complete("late", "YQ==");
  assert.deepEqual(await get(["late", "late"]), ["YQ==", "YQ=="]);
});

test("mixed task arguments share a single wait for repeated dependencies", async (t) => {
  const head = new Coordinator({ token: "test" });
  t.after(() => head.close());
  const { signal } = new AbortController();
  head.store.create("a");
  head.store.create("b");
  const result = head.resolveArgs([{ ref: "a" }, { value: "Yw==" }, { ref: "b" }, { ref: "a" }], signal);
  assert.equal(getEventListeners(signal, "abort").length, 1);
  head.store.complete("b", "Yg==");
  head.store.complete("a", "YQ==");
  assert.deepEqual(await result, ["YQ==", "Yw==", "Yg==", "YQ=="]);
  assert.equal(getEventListeners(signal, "abort").length, 0);
});

test("batch gets share one abort listener and preserve duplicates across spills", async (t) => {
  const store = new ObjectStore(1);
  t.after(() => store.close());
  const { signal } = new AbortController();
  for (const id of ["a", "b"]) store.create(id);
  const result = store.getMany(["a", "b", "a"], 5_000, signal);
  assert.equal(getEventListeners(signal, "abort").length, 1);
  store.complete("b", "Yg==");
  store.complete("a", "YQ==");
  assert.deepEqual(await result, ["YQ==", "Yg==", "YQ=="]);
  assert.equal(getEventListeners(signal, "abort").length, 0);
  assert.equal(store.listeners.size, 0);
});

test("timeouts, abort and shutdown release pending waits and reads", async () => {
  const store = new ObjectStore();
  const controller = new AbortController();
  const ids = ["a", "b", "c"];
  for (const id of ids) store.create(id);
  store.complete("b", "Yg==");
  assert.deepEqual(await store.wait(ids, 3, 1), { ready: ["b"], remaining: ["a", "c"] });
  await assert.rejects(store.getMany(ids, 1), GetTimeoutError);
  assert.equal(store.listeners.size, 0);
  const read = store.getMany(ids, undefined, controller.signal);
  const wait = store.wait(ids, 2, undefined, controller.signal);
  controller.abort();
  await assert.rejects(read, TaskCancelledError);
  await assert.rejects(wait, TaskCancelledError);
  assert.equal(store.listeners.size, 0);
  const pending = store.wait(ids, 3);
  const batch = store.getMany(ids);
  store.close();
  await assert.rejects(pending, UnavailableError);
  await assert.rejects(batch, UnavailableError);
  assert.equal(store.listeners.size, 0);
});
