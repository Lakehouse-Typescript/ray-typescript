# Ray TypeScript — Distributed tasks and actors

Run parallel tasks, stateful actors, and distributed data processing across Node.js workers in TypeScript. Start with two local CPUs and deploy the same worker modules to a cluster using Ray TypeScript’s own protocol.

Node.js 22.15.0+ · [`ray-typescript` on npm][lh-pkg] · [Ecosystem][lh-hub]

[Quick start](#getting-started) · [Actors](#actors) · [Data](#data) · [Features](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/FEATURES.md) · [Cluster deployment](#cluster-deployment) · [Development](#development) · [License](LICENSE)

## Getting started

The installed command is `ray`. Its aliases are `ray-ts` and `ray-typescript`.

Install the package in an empty directory with Node.js 22.15 or later.

```sh
npm install ray-typescript
```

Create two files in the same directory. The driver resolves the worker
relative to its own URL, so the pair can move together. Save the worker
function as `workloads.mts`.

```ts
export function square(value: number): number {
  return value * value;
}
```

Save the driver as `square.mts` next to the worker.

```ts
import { init } from "ray-typescript";

type Workers = { demo: typeof import("./workloads.mts") };
const ray = await init({
  numCpus: 2,
  modules: { demo: new URL("./workloads.mts", import.meta.url) },
});

try {
  const task = ray.tasks<Workers>();
  const square = task("demo", "square");
  const input = ray.put(7);
  const results = [square.remote(input), square.remote(8)];
  console.log(await ray.get(results));
} finally {
  await ray.close();
}
```

Run `node --experimental-strip-types square.mts`. It prints `[ 49, 64 ]`.
Both tasks are submitted before the driver waits for results. The first
submission uses an object reference and the second uses a number.
The module map checks the function name, arguments and result type.
The worker loads the function from the registered file.

## Tasks and objects

A top-level object reference is resolved before the task runs. References inside arrays, maps, sets, and objects remain references. Values are snapshotted when submitted and use Node's V8 serialization format.

`ray.get` accepts one reference or an array. A batch preserves input order and
repeated references. If one result fails, the batch rejects and the other tasks
keep running. The optional `timeoutMs` limits how long the batch waits.

`ray.wait` takes unique references and returns `ready` and `remaining` in input
order. Set `numReturns` to wait for more than one result. Failed tasks count
as ready. Call `ray.get` on a ready reference to read its value or catch its
error. Use `ray.cancel` to stop a running task or cancel pending work.

Tasks can use `getRuntime()` from `ray-typescript` to submit child tasks.
Blocking `get`, `wait` and `sleep` calls temporarily yield the parent's CPU.
Overlapping waits share that allocation. Each result can return as it arrives,
and the last blocking wait reacquires the CPU. This lets `Promise.all` run
several children on one CPU. With `Promise.race`, outstanding waits still
share the yielded CPU until they finish or the parent exits.

## Run the examples

For the following examples, use the [sample workloads](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/examples/workloads.ts).
They include the counter, data transformations, HTTP handler and training functions.

```sh
git clone https://github.com/Lakehouse-Typescript/ray-typescript.git
cd ray-typescript
npm ci
npm run build:examples
node .examples/demo.js
```

To run one example at a time, save this driver as `.examples/run.mts`.
Place the example's imports at the top, replace the log statement with its
body and run `node --experimental-strip-types .examples/run.mts`.

```ts
import { init } from "ray-typescript";

const ray = await init({
  numCpus: 2,
  modules: { demo: new URL("./workloads.js", import.meta.url) },
});

try {
  console.log(await ray.get(ray.task("demo", "square").remote(7)));
} finally {
  await ray.close();
}
```

## Actors

Actors keep state in a dedicated worker. Methods run in submission order by default. Set `maxConcurrency` to allow asynchronous methods to overlap in the same worker.

If an argument fails or is cancelled, that call fails before the method runs.
Later calls continue in order as soon as their own arguments are ready.

```ts
import type { Counter } from "./workloads.js";

const counter = ray.actor<typeof Counter>("demo", "Counter", {
  name: "counter",
  maxRestarts: 1,
}).remote(10);

console.log(await ray.get(counter.increment.remote(2))); // 12
const sameCounter = await ray.getActor<Counter>("counter");
await sameCounter.$kill();
```

Named actors are scoped by namespace. Owned actors live for their creating session. Set `lifetime: "detached"` to keep a named actor available after its creating session closes. A restarted actor runs its constructor again. Use checkpoints in application state when restoration is needed.

Use `nodeId` to pin a task or actor to one node. Work can wait for a node to register for the first time. When the head detects that a registered node was lost, pinned tasks fail with `NODE_LOST` and pinned actor calls fail with `ACTOR_DIED`, even with unlimited retries. A replacement with the same ID accepts fresh work. Set `softNodeAffinity: true` to allow placement on another eligible node.

## Placement groups

Placement groups reserve bundles atomically across available nodes. Strategies include `PACK`, `SPREAD`, `STRICT_PACK`, and `STRICT_SPREAD`.

```ts
const group = ray.createPlacementGroup(
  [{ CPU: 1 }, { CPU: 1 }],
  { strategy: "PACK" },
);

try {
  await group.ready({ timeoutMs: 30_000 });
  const task = ray.task("demo", "square", {
    ...group.options(0),
    captureChildTasks: true,
  });
  console.log(await ray.get(task.remote(5)));
} finally {
  await group.remove();
}
```

Child tasks use the parent placement group when `captureChildTasks` is enabled. Set it to `false` on a child to select the general resource pool. Groups reschedule missing bundles when nodes leave the cluster.

CPU, GPU, and custom resources are logical quantities. Fractional quantities are supported. Applications can use custom resources to describe node capabilities.

## Cluster deployment

Build the same workload modules on every participating node. The example
manifest at `examples/modules.json` resolves paths relative to its directory.

```json
{
  "demo": "../.examples/workloads.js"
}
```

From the checkout, start the head with a shared token of at least 24 characters.
Keep the head running while you start a worker in a second terminal.

```sh
npm run build:examples
export RAY_TOKEN="$(node -p 'require("node:crypto").randomBytes(32).toString("hex")')"
node dist/cli.js head --port 8265 --modules examples/modules.json --num-cpus 2
```

In another terminal, set `RAY_TOKEN` to the same shared token and run a worker.

```sh
node dist/cli.js worker --head-address http://127.0.0.1:8265 \
  --modules examples/modules.json --num-cpus 2
```

Inspect the cluster from a terminal with the shared token.

```sh
node dist/cli.js status --address http://127.0.0.1:8265
```

To submit a task to the cluster, save this as `.examples/cluster.mts` and run
`node --experimental-strip-types .examples/cluster.mts` with the same token.
The driver uses the module name from the manifest.

```ts
import { RayRuntime } from "ray-typescript";

const token = process.env.RAY_TOKEN;
if (!token) throw new Error("Set RAY_TOKEN to the cluster token");
const ray = await RayRuntime.connect("http://127.0.0.1:8265", token);
try {
  const task = ray.tasks<{ demo: typeof import("./workloads.js") }>();
  console.log(await ray.get(task("demo", "square").remote(7))); // 49
} finally {
  await ray.close();
}
```

Stop the worker and head with Ctrl+C. To manage both from an application,
use `startHead` and `startWorker`.

For multiple machines, bind each endpoint to a reachable private address. A wildcard listener requires `--advertise-host` with the machine's reachable host name or IP. The head and workers need network access to each other's advertised endpoints. The shared token grants full cluster access. Use a trusted private network or an encrypted network tunnel. The built-in HTTP transport carries tokens and data over the network.

## Data

`ray-typescript/data` provides lazy block transformations and distributed file operations.

```ts
import { fromItems } from "ray-typescript/data";
import type { Row } from "./workloads.js";

const data = fromItems(ray, [
  { group: "a", value: 1 },
  { group: "b", value: 2 },
], { parallelism: 2 });

const rows = await data
  .map<Row>("demo", "double")
  .filter("demo", "positive")
  .repartition(2)
  .takeAll();
console.log(rows.map(row => row.value)); // [2, 4]
```

Datasets support `map`, `filter`, `flatMap`, `mapBatches`, `limit`, `repartition`, `union`, `sort`, and `aggregateBy`. Actions include `count`, `take`, `takeAll`, `iterBatches`, and `materialize`. JSON Lines, CSV, and Parquet readers are available. JSON Lines and Parquet writers produce one file per block.

File paths must be accessible to the executing nodes. HTTP URLs are supported by readers. Global sorting and aggregation currently use a single worker, while block transformations and file operations run in parallel.

`aggregateBy` emits groups in first-seen order. `count` includes every row. `sum`, `mean`, `min`, and `max` use numeric values and return `null` for an empty set of numbers. The worker updates statistics per group and column in one pass over the rows.

## Serve

```ts
import { Serve } from "ray-typescript/serve";

const serve = new Serve(ray);
try {
  await serve.deploy("greet", {
    module: "demo",
    exportName: "greet",
    kind: "function",
    replicas: 2,
  });
  const address = await serve.listen();
  const response = await fetch(`${address}/greet`);
  console.log(await response.json()); // { message: "Hello from Ray", path: "/greet" }
} finally {
  await serve.close();
}
```

A deployment can use a function or a class with a `handle` method. Handles support `remote` and named class methods through `method`. HTTP routes receive a `ServeRequest` containing the method, URL, headers, and body. The `response` helper sets response status and headers. `scale` adjusts replica counts.

## Train

```ts
import { Trainer } from "ray-typescript/train";

const result = await new Trainer(ray, {
  scaling: { numWorkers: 2, resourcesPerWorker: { numCpus: 1 } },
  maxFailures: 1,
  checkpointPath: "./run.bin",
}).fit("demo", "train", { steps: 10 });

console.log(result.checkpoint); // { step: 10 }
```

A training function receives its configuration and a `TrainingContext` with `worldRank`, `worldSize`, the current attempt, the latest checkpoint, and `report`. Reports synchronize workers at each step. Rank zero can save a checkpoint that is restored on retry. The checkpoint path must be shared by the driver and the reporting worker.

The trainer reserves resources through a placement group by default. Set `placementStrategy` and `placementTimeoutMs` to control placement.

## Tune

```ts
import { gridSearch, Tuner } from "ray-typescript/tune";

const results = await new Tuner(ray, {
  metric: "loss",
  mode: "min",
  maxConcurrent: 2,
}).fit("demo", "objective", {
  rate: gridSearch(0.1, 0.2, 0.3),
});

console.log(results.getBestResult().config); // { rate: 0.2 }
```

To estimate the trial count, multiply the sizes of all `gridSearch` domains
by `numSamples`. For example, three rates and two samples give six trials.
The tuner checks the 100,000-trial limit before expanding the grid.

Search domains include `choice`, `gridSearch`, `uniform`, `logUniform`, and `randInt`. A trainable can return a metric or report intermediate metrics and checkpoints through `TrialContext`. The scheduler supports FIFO and asynchronous successive halving through the `scheduler` options.

## Runtime scope

The head coordinates scheduling and owns the object store. Objects spill to temporary local storage after the configured memory limit. Object data stays available for the lifetime of the head. Cluster state lives in the head process and a new head starts a new cluster. Worker modules are explicitly registered and should be deployed at the same version on every node.

`ray.state().tasks` lists all active tasks and actor calls, plus their completed
history in submission order. The head releases job inputs when work finishes.
By default it keeps every status record. For a long-running service, pass
`maxTaskHistory: 10000` to `init` or `startHead`, or use
`ray-ts head --max-task-history 10000`. This keeps the 10,000 most recent
completions, including failures and cancellations. Set the limit to `0` to
show only active work. Removing a status record leaves `get` and `wait`
unchanged. Results can still use memory and disk until the head stops.

Ray TypeScript uses HTTP and V8 serialization between its own nodes.
The [Ray Core concepts](https://docs.ray.io/en/latest/core/index.html) explain
the programming model. Use the [feature guide](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/FEATURES.md)
for the capabilities of this runtime.

## Stop waiting or stop a task

`await ray.get(ref, { timeoutMs: 500 })` limits the result wait. After a
`GetTimeoutError` the reference stays usable. Call `get` again to collect a
late result, or `await ray.cancel(ref)` to request task cancellation.

`await ray.wait([ref], { timeoutMs: 500 })` returns `ready` and `remaining`
when the wait ends. This is useful for polling several tasks. The head's
`maxObjectMemoryBytes` sets a budget for serialized results in memory.
The head spills the least recently read objects first. Results larger than the
budget go straight to disk. A storage error on the head ends the task or
actor call and surfaces through `get`. Retry explicitly after checking for
side effects the worker may already have produced.
Cancellation also leaves any earlier side effects in place.

## Resource cleanup

Use `await using` with `RayRuntime` to call `close()` on scope exit.

Keep the runtime in scope through the last result you consume. Cleanup waits for the
runtime to close.

## Narrow caught errors

Import `isRayError` from `ray-typescript` or `ray-typescript/errors`.
`isRayError(error, 'GET_TIMEOUT')` narrows `error.code` to `'GET_TIMEOUT'`.
Pass several values to match any of them, or just `error` to match the class.

## Development

Build and check the package from a local checkout.

```sh
npm ci
npm run typecheck
npm run demo
npm test
```

### Check large batch transforms

Compare `flatMap` and `mapBatches` on large outputs. The fixtures check row
order across blocks and keep a finite group mean even when the corresponding
sum overflows.

```sh
npm run build
node --test test/data-ops.test.mjs
```

[lh-pkg]: https://www.npmjs.com/package/ray-typescript
[lh-hub]: https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs
