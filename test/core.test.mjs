import assert from "node:assert/strict";
import { test } from "node:test";
import {
  ActorDiedError, GetTimeoutError, init, InvalidArgumentError,
  ObjectNotFoundError, TaskCancelledError, TaskExecutionError, WorkerCrashedError,
} from "../dist/index.js";

const modules = { work: new URL("./fixtures/workloads.mjs", import.meta.url) };

async function withRuntime(options, fn) {
  const runtime = await init({ modules, numCpus: 2, ...options });
  try { await fn(runtime); }
  finally { await runtime.close(); }
}

test("tasks execute in workers and resolve object dependencies", async () => {
  await withRuntime({}, async (ray) => {
    const task = ray.tasks();
    const square = task("work", "square");
    const add = task("work", "add");
    const value = ray.put(7);
    const first = square.remote(value);
    const second = add.remote(first, 2);
    assert.deepEqual(await ray.get([first, second]), [49, 51]);
    const identity = await ray.get(ray.task("work", "identity").remote());
    assert.ok(identity.threadId > 0);
    assert.equal(identity.context.attempt, 1);
    assert.ok(identity.context.taskId);
    assert.ok(identity.context.nodeId);
  });
});

test("objects are snapshots and spill to disk", async () => {
  await withRuntime({ maxObjectMemoryBytes: 8 }, async (ray) => {
    const original = { values: [1, 2], buffer: Buffer.from("hello"), big: 42n };
    const ref = ray.put(original);
    original.values.push(3);
    const first = await ray.get(ref);
    assert.deepEqual(first.values, [1, 2]);
    first.values.push(4);
    assert.deepEqual((await ray.get(ref)).values, [1, 2]);
    const state = await ray.state();
    assert.ok(state.objects.spilledBytes > 0);
    assert.ok(state.objects.memoryBytes <= 8);
  });
});

test("wait preserves input order and timeout leaves work running", async () => {
  await withRuntime({}, async (ray) => {
    const delay = ray.task("work", "delay");
    // Make completion order independent of worker startup times.
    const fast = delay.remote(5, 250);
    const slow = delay.remote(fast, "slow");
    const { ready, remaining } = await ray.wait([slow, fast], { numReturns: 1 });
    assert.deepEqual(ready, [fast]);
    assert.deepEqual(remaining, [slow]);
    await assert.rejects(ray.get(slow, { timeoutMs: 1 }), GetTimeoutError);
    assert.equal(await ray.get(slow), "slow");
    await assert.rejects(ray.wait([fast, fast]), InvalidArgumentError);
    await assert.rejects(ray.wait([fast], { numReturns: 2 }), InvalidArgumentError);
    assert.deepEqual(await ray.wait([]), { ready: [], remaining: [] });
  });
});

test("application errors propagate to dependent tasks", async () => {
  await withRuntime({}, async (ray) => {
    const failed = ray.task("work", "fail").remote();
    const dependent = ray.task("work", "square").remote(failed);
    await assert.rejects(ray.get(failed), (error) => error instanceof TaskExecutionError && error.cause.message === "work failed");
    await assert.rejects(ray.get(dependent), TaskExecutionError);
    await assert.rejects(ray.get(ray.ref("missing")), ObjectNotFoundError);
  });
});

test("worker crashes retry within the configured limit", async () => {
  await withRuntime({}, async (ray) => {
    assert.equal(await ray.get(ray.task("work", "crashOnce", { maxRetries: 1 }).remote()), 2);
    await assert.rejects(ray.get(ray.task("work", "crashAlways", { maxRetries: 0 }).remote()), WorkerCrashedError);
    const state = await ray.state();
    assert.ok(state.tasks.some((task) => task.attempt === 2 && task.state === "SUCCEEDED"));
  });
});

test("actor calls are serialized and named actors respect namespaces", async () => {
  await withRuntime({}, async (ray) => {
    const counter = ray.actor("work", "Counter", { name: "counter" }).remote(10);
    const calls = [
      counter.incrementSlow.remote(1, 30),
      counter.incrementSlow.remote(2, 1),
      counter.read.remote(),
    ];
    assert.deepEqual(await ray.get(calls), [11, 13, 13]);
    const other = await ray.getActor("counter");
    assert.equal(await ray.get(other.increment.remote(3)), 16);
    await assert.rejects(ray.getActor("counter", "other"), ObjectNotFoundError);
    await counter.$kill();
    await assert.rejects(ray.get(other.read.remote()), ActorDiedError);
    await assert.rejects(ray.getActor("counter"), ObjectNotFoundError);
  });
});

test("actor construction and method errors remain observable", async () => {
  await withRuntime({}, async (ray) => {
    const actor = ray.actor("work", "Counter").remote();
    await assert.rejects(ray.get(actor.$call("missing")), TaskExecutionError);
    assert.equal(await ray.get(actor.read.remote()), 0);
    const invalid = ray.actor("work", "Broken").remote();
    await assert.rejects(ray.get(invalid.read.remote()), ActorDiedError);
  });
});

test("actor restart resets state after a worker exits", async () => {
  await withRuntime({}, async (ray) => {
    const actor = ray.actor("work", "Counter", { maxRestarts: 1 }).remote(3);
    assert.equal(await ray.get(actor.increment.remote()), 4);
    await assert.rejects(ray.get(actor.crash.remote()), ActorDiedError);
    assert.equal(await ray.get(actor.read.remote()), 3);
    const state = await ray.state();
    assert.equal(state.actors[0].restarts, 1);
  });
});

test("cancellation stops running tasks and pending dependencies", async () => {
  await withRuntime({ numCpus: 1 }, async (ray) => {
    const delay = ray.task("work", "delay");
    const running = delay.remote(10_000, 1);
    const dependent = ray.task("work", "square").remote(running);
    await ray.cancel(dependent);
    await ray.cancel(running);
    await assert.rejects(ray.get(running), TaskCancelledError);
    await assert.rejects(ray.get(dependent), TaskCancelledError);
    assert.equal(await ray.get(ray.task("work", "square").remote(4)), 16);
  });
});

test("logical resources queue work without consuming an unavailable resource", async () => {
  await withRuntime({ numCpus: 1, resources: { custom: 1 } }, async (ray) => {
    const task = ray.task("work", "delay", { resources: { custom: 1 } });
    const first = task.remote(150, "first");
    const second = task.remote(1, "second");
    const impossible = task.withOptions({ resources: { custom: 2 } }).remote(1, "never");
    assert.deepEqual(await ray.get([first, second]), ["first", "second"]);
    await assert.rejects(ray.get(impossible, { timeoutMs: 10 }), GetTimeoutError);
    await ray.cancel(impossible);
    await assert.rejects(ray.get(impossible), TaskCancelledError);
    assert.equal((await ray.state()).nodes[0].available.CPU, 1);
  });
});

test("rejects invalid options and preserves nested references", async () => {
  await withRuntime({}, async (ray) => {
    assert.throws(() => ray.task("work", "square", { numCpus: -1 }), InvalidArgumentError);
    assert.throws(() => ray.actor("work", "Counter", { maxRestarts: -2 }), InvalidArgumentError);
    const ref = ray.put(1);
    const nested = await ray.get(ray.task("work", "echo").remote({ ref, repeated: ref }));
    assert.equal(nested.ref.id, ref.id);
    assert.equal(nested.ref, nested.repeated);
    assert.equal(await ray.get(nested.ref), 1);
  });
});

test("nested tasks yield their CPU and can return references", async () => {
  await withRuntime({ numCpus: 1 }, async (ray) => {
    const nested = ray.task("work", "nestedSquare").remote(6);
    assert.equal(await ray.get(nested, { timeoutMs: 8_000 }), 36);
    const many = ray.task("work", "nestedMany").remote([2, 3, 4]);
    assert.deepEqual(await ray.get(many, { timeoutMs: 8_000 }), [4, 9, 16]);
    const outer = await ray.get(ray.task("work", "nestedReference").remote(5));
    assert.equal(await ray.get(outer.result), 25);
    assert.equal((await ray.state()).nodes[0].available.CPU, 1);
  });
});

test("concurrent actor calls retain their own runtime context", async () => {
  await withRuntime({}, async (ray) => {
    const actor = ray.actor("work", "ConcurrentCounter", { maxConcurrency: 2 }).remote();
    const slow = actor.inspect.remote(100);
    const fast = actor.inspect.remote(1);
    const [first, second] = await ray.get([slow, fast]);
    assert.equal(first.before, first.after);
    assert.equal(second.before, second.after);
    assert.notEqual(first.before, second.before);
    assert.equal(second.active, 2);
  });
});

test("a missing local module fails without waiting for a worker", { timeout: 5000 }, async () => {
  await withRuntime({}, async (ray) => {
    await assert.rejects(ray.get(ray.task("missing", "square").remote(3)), /Unknown local module: missing/);
    assert.equal(await ray.get(ray.task("work", "square").remote(3)), 9);
  });
});
