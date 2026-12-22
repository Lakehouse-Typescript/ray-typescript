import assert from "node:assert/strict";
import { test } from "node:test";
import {
  GetTimeoutError, init, InvalidArgumentError, ObjectNotFoundError, TaskCancelledError,
} from "../dist/index.js";

const modules = { work: new URL("./fixtures/workloads.mjs", import.meta.url) };

test("placement groups reserve bundles atomically and release them on removal", async () => {
  const ray = await init({ modules, numCpus: 2, resources: { custom: 1 } });
  try {
    const impossible = ray.createPlacementGroup([{ CPU: 1 }, { CPU: 2 }]);
    await assert.rejects(impossible.ready({ timeoutMs: 10 }), GetTimeoutError);
    assert.equal((await ray.state()).nodes[0].available.CPU, 2);
    await impossible.remove();
    const group = ray.createPlacementGroup([{ CPU: 1, custom: 1 }, { CPU: 1 }], { name: "batch", strategy: "STRICT_PACK" });
    await group.ready({ timeoutMs: 1_000 });
    const state = await ray.state();
    assert.equal(state.nodes[0].available.CPU, 0);
    assert.equal(state.nodes[0].available.custom, 0);
    const found = await ray.getPlacementGroup("batch");
    const task = ray.task("work", "square", { ...found.options(0), resources: { custom: 1 } }).remote(4);
    assert.equal(await ray.get(task), 16);
    assert.throws(() => ray.task("work", "square", { ...group.options(0), nodeId: "x" }), InvalidArgumentError);
    const invalid = ray.task("work", "square", { ...group.options(1), resources: { custom: 1 } }).remote(2);
    await assert.rejects(ray.get(invalid), InvalidArgumentError);
    await group.remove();
    assert.equal((await ray.state()).nodes[0].available.CPU, 2);
    await assert.rejects(ray.getPlacementGroup("batch"), ObjectNotFoundError);
  } finally { await ray.close(); }
});

test("removing a placement group stops its tasks and actors", async () => {
  const ray = await init({ modules, numCpus: 2 });
  try {
    const group = ray.createPlacementGroup([{ CPU: 1 }, { CPU: 1 }]);
    await group.ready();
    const pending = ray.task("work", "delay", group.options(0)).remote(10_000, 1);
    const actor = ray.actor("work", "Counter", { ...group.options(1), numCpus: 1 }).remote(2);
    assert.equal(await ray.get(actor.read.remote()), 2);
    await group.remove();
    await assert.rejects(ray.get(pending), TaskCancelledError);
    await assert.rejects(ray.get(actor.read.remote()), { code: "ACTOR_DIED" });
    assert.equal((await ray.state()).nodes[0].available.CPU, 2);
  } finally { await ray.close(); }
});

test("nested tasks yield resources within their placement bundle", async () => {
  const ray = await init({ modules, numCpus: 1 });
  try {
    const group = ray.createPlacementGroup([{ CPU: 1 }]);
    await group.ready();
    const task = ray.task("work", "nestedSquare", { ...group.options(0), captureChildTasks: true }).remote(5);
    assert.equal(await ray.get(task, { timeoutMs: 5_000 }), 25);
    await group.remove();
  } finally { await ray.close(); }
});
