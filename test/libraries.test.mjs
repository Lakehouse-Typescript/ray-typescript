import assert from "node:assert/strict";
import { mkdtemp, readFile, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { gzipSync } from "node:zlib";
import { parquetWriteFile } from "hyparquet-writer";
import { init } from "../dist/index.js";
import { fromItems, readCsv, readJsonLines, readParquet } from "../dist/data.js";
import { Serve } from "../dist/serve.js";
import { Trainer } from "../dist/train.js";
import { choice, gridSearch, logUniform, randInt, sampleSpace, Tuner, uniform } from "../dist/tune.js";

const modules = { work: new URL("./fixtures/workloads.mjs", import.meta.url) };

async function withRuntime(options, fn) {
  const ray = await init({ modules, numCpus: 2, ...options });
  try { await fn(ray); } finally { await ray.close(); }
}

test("datasets fuse transforms and support barriers and aggregation", async () => {
  await withRuntime({}, async (ray) => {
    const data = fromItems(ray, [
      { group: "a", value: 1 }, { group: "b", value: -1 },
      { group: "a", value: 3 }, { group: "b", value: 4 },
    ], { parallelism: 9 });
    const transformed = data.map("work", "doubleValue").filter("work", "positive")
      .mapBatches("work", "batchValues", 2).repartition(2);
    assert.equal(await transformed.count(), 3);
    assert.deepEqual(await transformed.sort("value").take(2), [
      { group: "a", value: 3 }, { group: "a", value: 7 },
    ]);
    const grouped = await transformed.aggregateBy("group", {
      count: { op: "count" }, total: { op: "sum", column: "value" }, mean: { op: "mean", column: "value" },
    }).sort("group").takeAll();
    assert.deepEqual(grouped, [
      { group: "a", count: 2, total: 10, mean: 5 }, { group: "b", count: 1, total: 9, mean: 9 },
    ]);
    assert.equal(await data.flatMap("work", "duplicate").limit(3).count(), 3);
    assert.deepEqual(await fromItems(ray, [1, 2], { parallelism: 8 }).takeAll(), [1, 2]);
    const batches = [];
    for await (const batch of data.iterBatches(3)) batches.push(batch);
    assert.deepEqual(batches.map((batch) => batch.length), [3, 1]);
    assert.equal(await data.limit(1).union(data.limit(1)).count(), 2);
  });
});

test("datasets read and write JSON lines, CSV and Parquet", async () => {
  const directory = await mkdtemp(join(tmpdir(), "ray-data-test-"));
  try {
    await withRuntime({}, async (ray) => {
      const rows = [{ name: "User01", value: 1 }, { name: "User17", value: 2 }];
      const data = fromItems(ray, rows, { parallelism: 1 });
      const json = await data.writeJsonLines(join(directory, "json"));
      assert.deepEqual(await readJsonLines(ray, json).takeAll(), rows);
      assert.ok((await readFile(json[0], "utf8")).includes("User01"));
      const csv = join(directory, "rows.csv");
      await writeFile(csv, 'name,value\r\n"User01, A",1\r\n"User17 ""L""",2\r\n');
      assert.deepEqual(await readCsv(ray, csv).takeAll(), [
        { name: "User01, A", value: "1" }, { name: 'User17 "L"', value: "2" },
      ]);
      await writeFile(csv, '\uFEFFname\r\n"first\nline"\r\n""');
      assert.deepEqual(await readCsv(ray, csv).takeAll(), [{ name: "first\nline" }, { name: "" }]);
      const files = await data.writeParquet(join(directory, "parquet"), { name: "STRING", value: "INT32" });
      assert.deepEqual(await readParquet(ray, files).takeAll(), rows);
      assert.deepEqual(await readParquet(ray, files, { columns: ["name"] }).takeAll(), [{ name: "User01" }, { name: "User17" }]);
      const compressed = join(directory, "gzip.parquet");
      parquetWriteFile({ filename: compressed, codec: "GZIP", compressors: { GZIP: gzipSync }, columnData: [
        { name: "name", type: "STRING", data: ["User01", "User17"] },
        { name: "value", type: "INT32", data: [1, 2] },
      ] });
      assert.deepEqual(await readParquet(ray, compressed).takeAll(), rows);
      const nonempty = await data.repartition(4).writeParquet(join(directory, "split"), { name: "STRING", value: "INT32" });
      assert.equal(nonempty.length, 2);
      assert.deepEqual(await readParquet(ray, nonempty).takeAll(), rows);
    });
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("serve routes requests and scales actor replicas", async () => {
  await withRuntime({ numCpus: 3 }, async (ray) => {
    const serve = new Serve(ray);
    try {
      const adder = await serve.deploy("adder", {
        module: "work", exportName: "Adder", kind: "class", initArgs: [5], replicas: 2, routePrefix: "/adder",
      });
      assert.equal(await ray.get(adder.remote(3)), 8);
      assert.equal(await ray.get(adder.method("multiply", 4)), 20);
      await serve.scale("adder", 3);
      await serve.scale("adder", 1);
      await serve.deploy("echo", { module: "work", exportName: "httpEcho", kind: "function", routePrefix: "/api" });
      const address = await serve.listen();
      const result = await fetch(`${address}/api/test?q=1`, { method: "POST", body: "hello" });
      assert.equal(result.status, 201);
      assert.equal(result.headers.get("x-workload"), "echo");
      assert.deepEqual(await result.json(), { method: "POST", url: "/api/test?q=1", body: "hello" });
      assert.equal((await fetch(`${address}/apix`)).status, 404);
      await serve.remove("adder");
      assert.throws(() => adder.remote(1));
    } finally { await serve.close(); }
  });
});

test("training workers synchronize even on one CPU and write checkpoints", { timeout: 30_000 }, async () => {
  const directory = await mkdtemp(join(tmpdir(), "ray-train-test-"));
  try {
    await withRuntime({ numCpus: 1 }, async (ray) => {
      const path = join(directory, "checkpoint.bin");
      const result = await new Trainer(ray, {
        scaling: { numWorkers: 2 }, checkpointPath: path, reportTimeoutMs: 10_000, usePlacementGroup: false,
      }).fit("work", "train", { steps: 2, start: 4 });
      assert.equal(result.results.length, 2);
      assert.equal(result.reports.length, 4);
      assert.deepEqual(result.checkpoint, { step: 2 });
      assert.ok((await readFile(path)).length);
    });
  } finally { await rm(directory, { recursive: true, force: true }); }
});

test("training retries workers and restores the latest checkpoint", { timeout: 30_000 }, async () => {
  await withRuntime({}, async (ray) => {
    const result = await new Trainer(ray, {
      scaling: { numWorkers: 2 }, maxFailures: 1, reportTimeoutMs: 10_000,
    }).fit("work", "trainWithRetry", {});
    assert.equal(result.attempts, 2);
    assert.deepEqual(result.results.map((item) => item.attempt), [2, 2]);
    assert.deepEqual(result.results[0].previous, { saved: true });
  });
});

test("tuning checks the full trial count before sampling", () => {
  assert.deepEqual(sampleSpace({}, 2), [{}, {}]);
  assert.throws(() => sampleSpace({}, 100_001), /100000 trials/);
  assert.throws(() => sampleSpace({ x: gridSearch(1, 2), y: gridSearch(3, 4) }, 25_001), /100000 trials/);
});

test("tuning expands grids, records failures and selects the best result", async () => {
  assert.deepEqual(sampleSpace({ x: gridSearch(1, 2), y: gridSearch("a", "b") }, 2).length, 8);
  assert.deepEqual(sampleSpace({ x: uniform(0, 1), y: choice("a", "b"), z: randInt(1, 4), w: logUniform(0.1, 10) }, 3, 7),
    sampleSpace({ x: uniform(0, 1), y: choice("a", "b"), z: randInt(1, 4), w: logUniform(0.1, 10) }, 3, 7));
  await withRuntime({}, async (ray) => {
    const result = await new Tuner(ray, { metric: "loss", mode: "min", maxConcurrent: 2 })
      .fit("work", "objective", { x: gridSearch(-1, 0, 2, 3) });
    assert.equal(result.length, 4);
    assert.equal(result.results.filter((trial) => trial.status === "ERROR").length, 1);
    assert.equal(result.getBestResult().config.x, 2);
    assert.equal(result.getBestResult().metrics.loss, 0);
  });
});

test("ASHA stops trials and preserves their latest metrics", async () => {
  await withRuntime({}, async (ray) => {
    const result = await new Tuner(ray, {
      metric: "loss", mode: "min", maxConcurrent: 2, scheduler: { maxIterations: 2, minSamples: 2 },
    }).fit("work", "iterativeObjective", { x: gridSearch(1, 10, 3) });
    assert.ok(result.results.every((trial) => trial.status === "STOPPED"));
    assert.ok(result.results.every((trial) => trial.iterations <= 2));
    assert.ok(result.getBestResult().metrics.loss <= 1);
  });
});
