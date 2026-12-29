import { createServer } from "node:http";
import { pathToFileURL } from "node:url";
import { readBlock } from "../dist/parquet-io.js";
import assert from "node:assert/strict";
import { mkdtemp, readFile, readdir, rm, writeFile } from "node:fs/promises";
import { tmpdir } from "node:os";
import { join } from "node:path";
import { test } from "node:test";
import { readParquetLayout, writeParquet } from "parquet-typescript";
import { init, startHead, startWorker } from "ray-typescript";
import { fromItems, readParquet } from "ray-typescript/data";

async function directory(t) {
  const path = await mkdtemp(join(tmpdir(), "ray-parquet-"));
  t.after(() => rm(path, { recursive: true, force: true }));
  return path;
}

async function schema(path) {
  const { metadata } = await readParquetLayout(await readFile(path));
  return metadata.schema.slice(1).map(column => [
    column.name, column.converted_type ?? column.type, column.repetition_type,
  ]);
}

test("Parquet parts share field order, numeric widths and nullability across workers", async (t) => {
  const dir = await directory(t);
  const head = await startHead({ nodeId: "local", numCpus: 1 });
  t.after(() => head.close());
  const peer = await startWorker({ headAddress: head.address, token: head.token, nodeId: "peer", numCpus: 1 });
  t.after(() => peer.close());
  const ray = head.runtime;
  const rows = [
    { id: 1, price: 10 },
    { price: 12.25, id: 2, label: "promo", score: 3 },
    { id: 3, price: null, label: null },
    { id: 4, price: 1 },
  ];
  const expected = rows.map(row => ({ ...row, label: row.label ?? null, score: row.score ?? null }));
  for (const parallelism of [4, 1]) {
    const files = await fromItems(ray, rows, { parallelism }).writeParquet(join(dir, String(parallelism)), { score: "DOUBLE" });
    assert.equal(files.length, parallelism);
    for (const file of files) assert.deepEqual(await schema(file), [
      ["id", "INT32", "REQUIRED"],
      ["price", "DOUBLE", "OPTIONAL"],
      ["label", "UTF8", "OPTIONAL"],
      ["score", "DOUBLE", "OPTIONAL"],
    ]);
    assert.deepEqual(await readParquet(ray, files).takeAll(), expected);
    assert.deepEqual(await readParquet(ray, files, { columns: ["label"] }).takeAll(),
      expected.map(({ label }) => ({ label })));
  }
});

test("inference covers late values and full-width JavaScript numbers", async (t) => {
  const dir = await directory(t);
  const ray = await init({ numCpus: 1 });
  t.after(() => ray.close());
  const rows = Array.from({ length: 1003 }, (_, i) => ({
    id: i,
    epoch: [1728384000000, -2147483649, Number.MAX_SAFE_INTEGER][i - 1000] ?? i,
    price: i === 1000 ? 12.25 : i,
    quantity: i === 1001 ? null : i,
    text: i === 1002 ? "late" : null,
    signed: i % 2 ? -0 : 0,
  }));
  const files = await fromItems(ray, rows, { parallelism: 1 }).writeParquet(dir);
  assert.deepEqual(await schema(files[0]), [
    ["id", "INT32", "REQUIRED"],
    ["epoch", "DOUBLE", "REQUIRED"],
    ["price", "DOUBLE", "REQUIRED"],
    ["quantity", "INT32", "OPTIONAL"],
    ["text", "UTF8", "OPTIONAL"],
    ["signed", "DOUBLE", "REQUIRED"],
  ]);
  assert.deepEqual(await readParquet(ray, files).takeAll(), rows);
});

test("binary Parquet keys remain distinct from one another and from text", async (t) => {
  const dir = await directory(t);
  const ray = await init({ numCpus: 2 });
  t.after(() => ray.close());
  const rows = [
    { key: Uint8Array.of(0xff, 1), label: "🚀", id: 9007199254740993n },
    { key: Uint8Array.of(0xfe, 1), label: "abc", id: 2n },
    { key: Uint8Array.of(97, 98, 99), label: "abc", id: 3n },
    { key: null, label: null, id: null },
  ];
  const files = await fromItems(ray, rows, { parallelism: 2 }).writeParquet(dir);
  const data = readParquet(ray, files);
  assert.deepEqual(await data.takeAll(), rows);
  assert.deepEqual(await data.aggregateBy("key", { n: { op: "count" } }).takeAll(),
    rows.map(({ key }) => ({ key, n: 1 })));
});

test("literal Parquet field names survive projection and absent fields yield null", async (t) => {
  const dir = await directory(t);
  const ray = await init({ numCpus: 1 });
  t.after(() => ray.close());
  const names = ["__proto__", "constructor", "toString", "hasOwnProperty"];
  const expected = ["first", null].map(value => Object.fromEntries(names.map(name => [name, value])));
  const path = join(dir, "external.parquet");
  await writeFile(path, writeParquet(names.map(name => ({ name, type: "string" })), expected));
  assert.deepEqual(await readParquet(ray, path).takeAll(), expected);
  assert.deepEqual(await readParquet(ray, path, { columns: ["__proto__"] }).takeAll(),
    [{ ["__proto__"]: "first" }, { ["__proto__"]: null }]);
  const files = await fromItems(ray, [expected[0], {}], { parallelism: 2 }).writeParquet(dir);
  assert.deepEqual(await readParquet(ray, files).takeAll(), expected);
});

test("incompatible inferred types fail before any part is published", async (t) => {
  const dir = await directory(t);
  const ray = await init({ numCpus: 2 });
  t.after(() => ray.close());
  const data = fromItems(ray, [{ price: 1 }, { price: "2.50" }], { parallelism: 2 });
  await assert.rejects(data.writeParquet(dir), /price.*INT32.*STRING/);
  assert.deepEqual(await readdir(dir), []);
});

test("failed Parquet encoding preserves every prior part and cleans up sibling writes", async (t) => {
  const dir = await directory(t);
  const ray = await init({ numCpus: 1 });
  t.after(() => ray.close());
  const write = values => fromItems(ray, values.map(value => ({ value }))).writeParquet(dir, { value: "INT32" });
  const files = await write([7, 8]);
  const contents = () => Promise.all(files.map(file => readFile(file)));
  const before = await contents();
  for (const invalid of [[9, 7.5], [7.5, 9]]) {
    await assert.rejects(write(invalid), /integer|INT32/i);
    assert.deepEqual(await contents(), before);
    assert.deepEqual((await readdir(dir)).sort(), ["part-00000.parquet", "part-00001.parquet"]);
  }
  assert.deepEqual(await readParquet(ray, await write([9, 10])).takeAll(), [{ value: 9 }, { value: 10 }]);
});

test("typed Parquet columns preserve dates, JSON, variants, files and half-precision boundaries", async (t) => {
  const dir = await directory(t);
  const ray = await init({ numCpus: 1 });
  t.after(() => ray.close());
  const uuid = "f6e31d56-1a52-489e-b056-eaaa79835dd8";
  const rows = [-0, 2 ** -24, 1 + 2 ** -11, 65504].map((value, i) => ({
    value, stamp: new Date(i - 2), data: { path: ["β", null, i] }, uuid,
    v: { count: 9007199254740993n }, file: { inline: Uint8Array.of(12, i) },
  }));
  const [path] = await fromItems(ray, rows, { parallelism: 1 }).writeParquet(dir, {
    value: "FLOAT16", uuid: "UUID", v: "VARIANT", file: "FILE",
  });
  const { tree } = await readParquetLayout(await readFile(path));
  assert.deepEqual(tree.children.map(({ element }) => element.logical_type.type),
    ["FLOAT16", "TIMESTAMP", "JSON", "UUID", "VARIANT", "FILE"]);
  const typed = await readParquet(ray, pathToFileURL(path).href).takeAll();
  assert.deepEqual(typed.map(({ file, ...row }) => ({ ...row, file: { inline: file.inline } })),
    rows.map((row, i) => ({ ...row, value: i === 2 ? 1 : row.value })));
});

test("HTTP projections read byte ranges, handle whole files and reject mismatched ranges", async (t) => {
  const bytes = writeParquet([
    { name: "id", type: "long" }, { name: "payload", type: "binary" },
  ], [{ id: 9007199254740993n, payload: new Uint8Array(200000) }], { compression: "uncompressed" });
  const requests = [];
  const server = createServer((req, res) => {
    const range = /^bytes=(\d+)-(\d+)$/.exec(req.headers.range ?? "");
    if (!range) return res.writeHead(400).end();
    const start = Number(range[1]), end = Number(range[2]);
    requests.push([start, end]);
    if (req.url === "/all") return res.writeHead(200).end(bytes);
    res.writeHead(206, { "Content-Range": `bytes ${req.url === "/bad" ? start + 1 : start}-${end}/${bytes.length}` });
    res.end(bytes.subarray(start, end + 1));
  });
  await new Promise(resolve => server.listen(0, "127.0.0.1", resolve));
  t.after(() => server.close());
  const base = `http://127.0.0.1:${server.address().port}`;
  const rows = [{ id: 9007199254740993n }];
  assert.deepEqual(await readBlock(base + "/project", ["id"]), rows);
  assert.ok(requests.length > 1);
  assert.ok(requests.reduce((n, [start, end]) => n + end - start + 1, 0) < bytes.length);
  requests.length = 0;
  assert.deepEqual(await readBlock(base + "/all", ["id"]), rows);
  assert.equal(requests.length, 1);
  await assert.rejects(readBlock(base + "/bad"), /byte range/);
});
