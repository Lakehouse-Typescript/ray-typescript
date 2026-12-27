import assert from "node:assert/strict";
import { test } from "node:test";
import {
  GetTimeoutError, init, InvalidArgumentError, ObjectNotFoundError, RayRuntime, TaskCancelledError,
} from "../dist/index.js";
import { Coordinator } from "../dist/coordinator.js";
import { placeBundles } from "../dist/placement.js";

const modules = { work: new URL("./fixtures/workloads.mjs", import.meta.url) };

test("STRICT_SPREAD leaves the only GPU node for the bundle that needs it", async (t) => {
  const head = new Coordinator({ token: "test" });
  t.after(() => head.close());
  const ray = await RayRuntime.open(head.dispatch);
  // Distinct CPU capacities used to force a permutation search past its visit limit.
  for (let i = 0; i < 10; i++) {
    head.addLocalNode(`n${i}`, {}, { CPU: i + 2, GPU: i === 0 ? 1 : 0 }, []);
  }
  const before = (await ray.state()).nodes;
  const bundles = [...Array.from({ length: 9 }, () => ({ CPU: 2 })), { GPU: 1 }];
  const group = ray.createPlacementGroup(bundles, { strategy: "STRICT_SPREAD" });
  await group.ready({ timeoutMs: 1000 });
  const { placementGroups, nodes } = await ray.state();
  const { nodeIds } = placementGroups[0];
  assert.equal(nodeIds[9], "n0");
  assert.deepEqual(new Set(nodeIds), new Set(before.map(node => node.id)));
  assert.deepEqual(nodes[0].available, { CPU: 2, GPU: 0 });
  for (const node of nodes.slice(1)) assert.equal(node.available.CPU, node.resources.CPU - 2);
  await group.remove();
  assert.deepEqual((await ray.state()).nodes, before);
});

test("STRICT_SPREAD can move multiple new bundles while keeping surviving assignments fixed", () => {
  const nodes = [
    { id: "fixed", available: { GPU: 1 } },
    { id: "a", available: { CPU: 2, GPU: 0.5 } },
    { id: "b", available: { CPU: 2, custom: 1 } },
    { id: "c", available: { custom: 1 } },
  ];
  const bundles = [{ CPU: 2 }, { CPU: 1 }, { custom: 1 }, { GPU: 0.5 }];
  const fixed = [undefined, "fixed", undefined, undefined];
  assert.deepEqual(placeBundles(bundles, nodes, fixed, "STRICT_SPREAD"), ["b", "fixed", "c", "a"]);
  assert.deepEqual(fixed, [undefined, "fixed", undefined, undefined]);
});

test("STRICT_SPREAD rejects competing bundles without reserving any resources", () => {
  const nodes = [
    { id: "a", available: { CPU: 2, GPU: 2 } },
    { id: "b", available: { CPU: 2 } },
    { id: "c", available: { CPU: 2 } },
  ];
  const before = structuredClone(nodes);
  const bundles = [{ CPU: 2 }, { GPU: 1 }, { GPU: 1 }];
  assert.equal(placeBundles(bundles, nodes, bundles.map(() => undefined), "STRICT_SPREAD"), undefined);
  assert.deepEqual(nodes, before);
});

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
