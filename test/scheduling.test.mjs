import assert from "node:assert/strict";
import { test } from "node:test";
import { init, InvalidArgumentError, RayRuntime, startHead, TaskCancelledError, TaskExecutionError } from "../dist/index.js";
import { Coordinator } from "../dist/coordinator.js";

const modules = { work: new URL("./fixtures/workloads.mjs", import.meta.url) };

test("failed dependencies unblock later calls on an idle actor in submission order", async (t) => {
  const ray = await init({ modules, numCpus: 1 });
  t.after(() => ray.close());
  const counter = ray.actor("work", "Counter").remote(10);
  assert.equal(await ray.get(counter.read.remote()), 10);

  const failed = ray.task("work", "fail").remote();
  const skipped = counter.increment.remote(failed);
  const next = [counter.increment.remote(3), counter.increment.remote(4), counter.read.remote()];
  await assert.rejects(ray.get(skipped), TaskExecutionError);
  // No further submissions or completions to wake the actor.
  assert.deepEqual(await ray.get(next, { timeoutMs: 3000 }), [13, 17, 17]);
  assert.equal((await ray.state()).tasks.find(task => task.id === skipped.id).attempt, 0);
});

test("cancelling a dependency releases a blocked queue without bypassing the first call", async (t) => {
  const ray = await init({ modules, numCpus: 1 });
  t.after(() => ray.close());
  const counter = ray.actor("work", "Counter").remote();
  await ray.get(counter.read.remote());
  const dependency = ray.task("work", "square", { numCpus: 2 }).remote(5);
  const blocked = counter.increment.remote(dependency);
  const good = counter.increment.remote(1);
  assert.deepEqual((await ray.wait([good], { timeoutMs: 0 })).ready, []);
  await ray.cancel(dependency);
  await assert.rejects(ray.get(blocked), TaskCancelledError);
  assert.equal(await ray.get(good, { timeoutMs: 3000 }), 1);
});

test("finished jobs leave the scheduler, while state keeps compact snapshots and results", async (t) => {
  const head = new Coordinator({ token: "test" });
  t.after(() => head.close());
  const ok = { ok: true, value: "YQ==" };
  head.addLocalNode("local", {
    task: async () => ok, createActor: async () => ok, callActor: async () => ok, killActor: async () => {},
  }, { CPU: 1, GPU: 0 }, ["work"]);
  const dispatch = head.dispatch;
  await dispatch("session.open", { id: "s", namespace: "test" });
  const submission = { sessionId: "s", definition: { module: "work", exportName: "echo" }, options: {}, args: [] };
  await dispatch("actor.create", { ...submission, id: "actor" });
  const payload = Buffer.alloc(64 * 1024).toString("base64");
  for (let i = 0; i < 100; i++) {
    const id = String(i);
    const args = [{ value: payload }];
    if (i % 2) await dispatch("task.submit", { ...submission, id, args });
    else await dispatch("actor.call", { id, args, sessionId: "s", actorId: "actor", method: "echo" });
    assert.equal(await dispatch("object.get", { id }), ok.value);
  }
  assert.equal(head.tasks.size, 0);
  const { tasks } = await dispatch("cluster.state", {});
  assert.equal(tasks.length, 100);
  assert.deepEqual(tasks[0], { id: "0", nodeId: "local", state: "SUCCEEDED", attempt: 1, actorId: "actor" });
  tasks[0].state = "FAILED";
  assert.equal((await dispatch("cluster.state", {})).tasks[0].state, "SUCCEEDED");
  assert.equal(await dispatch("object.get", { id: "0" }), ok.value);
});

test("history evicts by completion order, keeps active work and never evicts results", async (t) => {
  const head = await startHead({ modules, numCpus: 1, maxTaskHistory: 2, maxObjectMemoryBytes: 0 });
  let ray;
  t.after(async () => {
    try { await ray?.close(); }
    finally { await head.close(); }
  });
  ray = await RayRuntime.connect(head.address, head.token);
  const blocked = ray.task("work", "square", { numCpus: 2 });
  const first = blocked.remote(1);
  const active = blocked.remote(2);
  const success = ray.task("work", "square").remote(5);
  assert.equal(await ray.get(success), 25);
  const failed = ray.task("work", "fail").remote();
  await assert.rejects(ray.get(failed), TaskExecutionError);
  await ray.cancel(first);
  const actor = ray.actor("work", "Counter").remote();
  const last = actor.increment.remote(2);
  assert.equal(await ray.get(last), 2);
  const tasks = (await ray.state()).tasks;
  assert.deepEqual(tasks.map(task => [task.id, task.state]), [
    [first.id, "CANCELLED"], [active.id, "PENDING"], [last.id, "SUCCEEDED"],
  ]);
  await ray.cancel(success);
  assert.equal(await ray.get(success), 25);
  await assert.rejects(ray.get(failed), TaskExecutionError);
  await assert.rejects(ray.get(first), TaskCancelledError);
  assert.deepEqual((await ray.wait([success, failed], { numReturns: 2 })).ready, [success, failed]);
  await ray.cancel(active);
  assert.deepEqual((await ray.state()).tasks.map(task => task.id), [active.id, last.id]);
});

test("zero history retains live work and retries, invalid limits fail at startup", async (t) => {
  for (const maxTaskHistory of [-1, 0.5, NaN, Infinity, Number.MAX_SAFE_INTEGER + 1]) {
    await assert.rejects(init({ maxTaskHistory }), InvalidArgumentError);
  }
  const ray = await init({ modules, numCpus: 1, maxTaskHistory: 0 });
  t.after(() => ray.close());
  const waiting = ray.task("work", "square", { numCpus: 2 }).remote(7);
  const retry = ray.task("work", "crashOnce", { maxRetries: 1 }).remote();
  assert.equal(await ray.get(retry), 2);
  assert.deepEqual((await ray.state()).tasks.map(task => task.id), [waiting.id]);
  await ray.cancel(waiting);
  assert.deepEqual((await ray.state()).tasks, []);
  await assert.rejects(ray.get(waiting), TaskCancelledError);
});
