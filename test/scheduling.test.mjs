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

test("task and actor submissions snapshot resource requirements before dispatch", async (t) => {
  const ray = await init({ modules, numCpus: 1, resources: { custom: 1 } });
  t.after(() => ray.close());
  const options = { numCpus: 1, resources: { custom: 1 } };
  const task = ray.task("work", "square", options).remote(9);
  const actor = ray.actor("work", "Counter", options).remote(7);
  options.resources.custom = 2;
  options.numCpus = 2;
  assert.equal(await ray.get(task, { timeoutMs: 3000 }), 81);
  assert.equal(await ray.get(actor.read.remote(), { timeoutMs: 3000 }), 7);
  await actor.$kill();
  assert.equal((await ray.state()).nodes[0].available.custom, 1);
});

test("a saturated worker checks each placement requirement once per scheduling pass", async (t) => {
  const head = new Coordinator({ token: "test", maxTaskHistory: 1 });
  const gate = Promise.withResolvers();
  t.after(async () => { gate.resolve(); await head.close(); });
  const started = [];
  head.addLocalNode("local", {
    async task({ context }) {
      started.push(context.taskId);
      if (context.taskId === "gate") await gate.promise;
      return { ok: true, value: "YQ==" };
    },
    cancel: async () => {},
  }, { CPU: 1, GPU: 0, x: 1, y: 1 }, ["work"]);
  const dispatch = head.dispatch;
  await dispatch("session.open", { id: "s", namespace: "test" });
  const submit = (id, options = {}, module = "work") => dispatch("task.submit", {
    sessionId: "s", id, options, args: [], definition: { module, exportName: "f" },
  });
  const selection = t.mock.method(head, "selectNode");
  await submit("gate");
  const ids = Array.from({ length: 128 }, (_, i) => String(i));
  for (const [i, id] of ids.entries()) {
    await submit(id, { resources: i % 2 ? { x: 1, y: 1 } : { y: 1, x: 1 }, maxRetries: i % 3 });
  }
  assert.equal(selection.mock.callCount(), 2);
  // The first and a middle element can disappear before the queue runs.
  for (const id of ["0", "50"]) await dispatch("task.cancel", { id });
  await submit("zero", { numCpus: 0 });
  await dispatch("object.get", { id: "zero", timeoutMs: 1000 });
  assert.deepEqual(started, ["gate", "zero"]);
  gate.resolve();
  await dispatch("object.get", { id: ids.at(-1), timeoutMs: 3000 });
  assert.deepEqual(started, ["gate", "zero", ...ids.filter(id => id !== "0" && id !== "50")]);
  assert.ok(selection.mock.callCount() <= 3 * ids.length + 5);
  assert.equal((await dispatch("cluster.state", {})).nodes[0].available.CPU, 1);
});

test("different placement needs interleave in order and blocked queues do not prevent runnable work", async (t) => {
  const head = new Coordinator({ token: "test" });
  t.after(() => head.close());
  const dispatch = head.dispatch;
  await dispatch("session.open", { id: "s", namespace: "test" });
  const submit = (id, options = {}, module = "work") => dispatch("task.submit", {
    sessionId: "s", id, options, args: [], definition: { module, exportName: "f" },
  });
  await submit("missing", {}, "unregistered");
  await submit("pinned", { nodeId: "other" });
  await submit("gpu", { numGpus: 1 });
  await submit("custom", { resources: { absent: 1 } });
  await submit("a");
  await submit("b", { nodeId: "other", softNodeAffinity: true });
  await submit("c");
  await submit("d", { resources: { x: 1 } });
  await submit("e", { nodeId: "other", softNodeAffinity: true });
  await submit("f");
  const started = [];
  head.addLocalNode("local", {
    async task({ context }) {
      started.push(context.taskId);
      return { ok: true, value: "YQ==" };
    },
    cancel: async () => {},
  }, { CPU: 6, GPU: 0, x: 1 }, ["work"]);
  await dispatch("object.get", { id: "f", timeoutMs: 1000 });
  assert.deepEqual(started, ["a", "b", "c", "d", "e", "f"]);
  assert.deepEqual((await dispatch("cluster.state", {})).objects,
    { ready: 6, pending: 4, failed: 0, memoryBytes: 6, spilledBytes: 0 });
});

test("overlapping child gets share a single CPU, including inside a placement group", async (t) => {
  const ray = await init({ modules, numCpus: 1 });
  t.after(() => ray.close());
  const values = [7, 3, 1, 5, 2];
  const parent = ray.task("work", "concurrentGets");
  assert.deepEqual(await ray.get(parent.remote(values), { timeoutMs: 8000 }), values);
  assert.equal((await ray.state()).nodes[0].available.CPU, 1);
  const group = await ray.createPlacementGroup([{ CPU: 1 }]).ready();
  const inside = parent.withOptions({ ...group.options(0), captureChildTasks: true });
  assert.deepEqual(await ray.get(inside.remote(values), { timeoutMs: 8000 }), values);
  assert.equal((await ray.state()).nodes[0].available.CPU, 0);
  const next = ray.task("work", "square", group.options(0)).remote(4);
  assert.equal(await ray.get(next, { timeoutMs: 3000 }), 16);
  await group.remove();
  assert.equal((await ray.state()).nodes[0].available.CPU, 1);
});

test("a Promise.race winner returns while another child is blocked", async (t) => {
  const ray = await init({ modules, numCpus: 1, maxTaskHistory: 0 });
  t.after(() => ray.close());
  const race = ray.task("work", "raceChildren").remote();
  assert.equal(await ray.get(race, { timeoutMs: 5000 }), 36);
  const state = await ray.state();
  assert.equal(state.nodes[0].available.CPU, 1);
  assert.equal(state.tasks.length, 0);
});

test("a new wait can overlap CPU reacquisition and cancelling a parent removes the resume", async (t) => {
  const head = new Coordinator({ token: "test" });
  const gates = { parent: Promise.withResolvers(), blocker: Promise.withResolvers() };
  const ok = { ok: true, value: "YQ==" };
  t.after(async () => {
    for (const gate of Object.values(gates)) gate.resolve(ok);
    await head.close();
  });
  head.addLocalNode("local", {
    task: ({ context }) => gates[context.taskId].promise,
    cancel: async () => { gates.parent.resolve(ok); },
  }, { CPU: 1, GPU: 0 }, ["work"]);
  const dispatch = head.dispatch;
  await dispatch("session.open", { id: "s", namespace: "test" });
  const submit = id => dispatch("task.submit", {
    sessionId: "s", id, options: {}, args: [], definition: { module: "work", exportName: "f" },
  });
  await submit("parent");
  head.store.create("first");
  head.store.create("second");
  const first = dispatch("object.get", { callerTaskId: "parent", id: "first" });
  await submit("blocker");
  head.store.complete("first", ok.value);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(head.resumes.size, 1);
  const second = dispatch("object.wait", { callerTaskId: "parent", ids: ["second"], numReturns: 1 });
  const cancelled = assert.rejects(second, TaskCancelledError);
  assert.equal(head.resumes.size, 0);
  assert.equal(await first, ok.value);
  head.store.complete("second", ok.value);
  await new Promise(resolve => setImmediate(resolve));
  assert.equal(head.resumes.size, 1);
  await dispatch("task.cancel", { id: "parent" });
  await cancelled;
  assert.equal(head.resumes.size, 0);
  assert.equal((await dispatch("cluster.state", {})).nodes[0].available.CPU, 0);
  gates.blocker.resolve(ok);
  await dispatch("object.get", { id: "blocker" });
  assert.equal((await dispatch("cluster.state", {})).nodes[0].available.CPU, 1);
});
