import assert from "node:assert/strict";
import { spawn } from "node:child_process";
import { randomBytes } from "node:crypto";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { fileURLToPath } from "node:url";
import { setTimeout as sleep } from "node:timers/promises";
import { RayRuntime, startHead, UnavailableError } from "../dist/index.js";

const cli = fileURLToPath(new URL("../dist/cli.js", import.meta.url));
const workload = fileURLToPath(new URL("./fixtures/workloads.mjs", import.meta.url));

async function startProcess(head, manifest, id) {
  const child = spawn(process.execPath, [
    cli, "worker", "--head-address", head.address, "--modules", manifest,
    "--num-cpus", "1", "--node-id", id,
  ], { env: { ...process.env, RAY_TOKEN: head.token }, stdio: ["ignore", "pipe", "pipe"] });
  let stderr = "";
  child.stderr.setEncoding("utf8").on("data", (chunk) => { stderr += chunk; });
  await new Promise((resolve, reject) => {
    const timer = setTimeout(() => reject(new Error(`Worker startup timed out: ${stderr}`)), 10_000);
    child.stdout.setEncoding("utf8").on("data", (chunk) => {
      if (chunk.includes(`Worker ${id} listening`)) { clearTimeout(timer); resolve(); }
    });
    child.once("exit", (code) => { clearTimeout(timer); reject(new Error(`Worker exited ${code}: ${stderr}`)); });
  }).catch((error) => { child.kill("SIGKILL"); throw error; });
  return child;
}

async function stop(child, signal = "SIGTERM") {
  if (!child || child.exitCode !== null || child.signalCode !== null) return;
  await new Promise((resolve) => { child.once("exit", resolve); child.kill(signal); });
}

async function eventually(check, timeoutMs = 10_000) {
  const deadline = Date.now() + timeoutMs;
  do {
    if (await check()) return;
    await sleep(30);
  } while (Date.now() < deadline);
  throw new Error("Condition was not reached before timeout");
}

test("separate nodes execute work and recover after a node is lost", async () => {
  const directory = await mkdtemp(join(tmpdir(), "ray-ts-test-"));
  const manifest = join(directory, "modules.json");
  await writeFile(manifest, JSON.stringify({ work: workload }));
  const head = await startHead({ includeLocalNode: false, nodeTimeoutMs: 1_500, token: randomBytes(32).toString("hex") });
  let first;
  let second;
  let third;
  let fourth;
  let client;
  try {
    first = await startProcess(head, manifest, "first");
    second = await startProcess(head, manifest, "second");
    await assert.rejects(RayRuntime.connect(head.address, "wrong-token"), UnavailableError);
    client = await RayRuntime.connect(head.address, head.token, { namespace: "remote" });
    const group = client.createPlacementGroup([{ CPU: 1 }, { CPU: 1 }], { strategy: "STRICT_SPREAD" });
    await group.ready({ timeoutMs: 5_000 });
    const groupState = (await client.state()).placementGroups.find((item) => item.id === group.id);
    assert.equal(new Set(groupState.nodeIds).size, 2);
    const grouped = await client.get([0, 1].map((index) => client.task("work", "identity", group.options(index)).remote()));
    assert.equal(new Set(grouped.map((item) => item.context.nodeId)).size, 2);
    await group.remove();
    const identity = await client.get(client.task("work", "identity", { nodeId: "first" }).remote());
    assert.equal(identity.context.nodeId, "first");
    assert.equal(identity.context.namespace, "remote");
    const counter = client.actor("work", "Counter", {
      name: "shared", lifetime: "detached", nodeId: "first", softNodeAffinity: true, maxRestarts: 1,
    }).remote(8);
    assert.equal(await client.get(counter.increment.remote()), 9);
    const pending = client.task("work", "slowOnFirstAttempt", {
      nodeId: "first", softNodeAffinity: true, maxRetries: 1,
    }).remote();
    await eventually(async () => (await client.state()).tasks.some((task) => task.id === pending.id && task.state === "RUNNING"));
    await sleep(150);
    await stop(first, "SIGKILL");
    const recovered = await client.get(pending, { timeoutMs: 15_000 });
    assert.equal(recovered.nodeId, "second");
    assert.equal(recovered.attempt, 2);
    await eventually(async () => (await client.state()).actors.some((actor) =>
      actor.id === counter.$id && actor.state === "ALIVE" && actor.nodeId === "second"));
    assert.equal(await client.get(counter.read.remote()), 8);
    const lookup = await head.runtime.getActor("shared", "remote");
    assert.equal(await head.runtime.get(lookup.increment.remote(2)), 10);
    await client.close();
    client = undefined;
    assert.equal(await head.runtime.get(lookup.read.remote()), 10);
    await lookup.$kill();
    const state = await head.runtime.state();
    assert.equal(state.nodes.find((node) => node.id === "first").alive, false);
    assert.equal(state.nodes.find((node) => node.id === "second").alive, true);
    third = await startProcess(head, manifest, "third");
    const placement = head.runtime.createPlacementGroup([{ CPU: 1 }, { CPU: 1 }], { strategy: "STRICT_SPREAD" });
    await placement.ready({ timeoutMs: 5_000 });
    await stop(second, "SIGKILL");
    await eventually(async () => (await head.runtime.state()).placementGroups.some((item) =>
      item.id === placement.id && item.state === "RESCHEDULING"));
    fourth = await startProcess(head, manifest, "fourth");
    await placement.ready({ timeoutMs: 8_000 });
    const restored = (await head.runtime.state()).placementGroups.find((item) => item.id === placement.id);
    assert.deepEqual(new Set(restored.nodeIds), new Set(["third", "fourth"]));
    await placement.remove();
  } finally {
    await client?.close();
    await stop(first);
    await stop(second);
    await stop(third);
    await stop(fourth);
    await head.close();
    await rm(directory, { recursive: true, force: true });
  }
});

test("hard affinity fails running and queued work on loss, including actor calls, without blocking a replacement", { timeout: 30000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "ray-affinity-"));
  const manifest = join(directory, "modules.json");
  await writeFile(manifest, JSON.stringify({ work: workload }));
  const head = await startHead({ includeLocalNode: false, nodeTimeoutMs: 1500 });
  const ray = head.runtime;
  const pinned = { nodeId: "pinned" };
  let first, spare, replacement;
  try {
    const early = ray.task("work", "square", pinned).remote(3);
    await eventually(async () => (await ray.state()).tasks.some(t => t.id === early.id && t.state === "PENDING"));
    first = await startProcess(head, manifest, "pinned");
    assert.equal(await ray.get(early), 9);
    spare = await startProcess(head, manifest, "spare");
    const actor = ray.actor("work", "Counter", { ...pinned, name: "counter", maxRestarts: -1 }).remote(4);
    assert.equal(await ray.get(actor.read.remote()), 4);
    const active = ray.task("work", "delay", { ...pinned, maxRetries: -1 }).remote(60000, 1);
    await eventually(async () => (await ray.state()).tasks.some(t => t.id === active.id && t.state === "RUNNING"));
    const queued = ray.task("work", "square", pinned).remote(2);
    const dependent = ray.task("work", "square").remote(queued);
    const pendingActor = ray.actor("work", "Counter", { ...pinned, numCpus: 1 }).remote(5);
    const call = pendingActor.read.remote();
    const soft = ray.task("work", "identity", { ...pinned, softNodeAffinity: true }).remote();
    assert.equal((await ray.get(soft)).context.nodeId, "spare");
    await stop(first, "SIGKILL");
    await eventually(async () => (await ray.state()).nodes.some(n => n.id === "pinned" && !n.alive));
    for (const ref of [active, queued, dependent, ray.task("work", "square", pinned).remote(3)]) {
      await assert.rejects(ray.get(ref, { timeoutMs: 2000 }), { code: "NODE_LOST" });
    }
    const late = ray.actor("work", "Counter", { ...pinned, name: "counter" }).remote(8);
    for (const ref of [call, actor.read.remote(), late.read.remote()]) {
      await assert.rejects(ray.get(ref, { timeoutMs: 2000 }), { code: "ACTOR_DIED" });
    }
    await assert.rejects(ray.getActor("counter"), { code: "OBJECT_NOT_FOUND" });
    replacement = await startProcess(head, manifest, "pinned");
    assert.equal(await ray.get(ray.task("work", "square", pinned).remote(7)), 49);
    assert.equal(await ray.get(early), 9);
    const recovered = ray.actor("work", "Counter", { ...pinned, name: "counter" }).remote(11);
    assert.equal(await ray.get(recovered.read.remote()), 11);
    const state = await ray.state();
    assert.equal(state.tasks.find(t => t.id === active.id).attempt, 1);
    assert.equal(state.tasks.find(t => t.id === queued.id).attempt, 0);
    assert.equal(state.tasks.find(t => t.id === queued.id).state, "FAILED");
  } finally {
    await Promise.all([stop(first), stop(spare), stop(replacement)]);
    await head.close();
    await rm(directory, { recursive: true, force: true });
  }
});
