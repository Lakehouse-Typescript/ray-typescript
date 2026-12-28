# Ray TypeScript — Parallel tasks and distributed actors in Node.js

Run functions in parallel across Node.js workers and keep state in actors. Start on two local CPUs, then deploy the same worker modules to a cluster using the Ray TypeScript protocol.

Node.js 22.15+ · [`ray-typescript` on npm](https://www.npmjs.com/package/ray-typescript) · [Quick start](#quick-start) · [Features](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/FEATURES.md) · [Tasks, actors and clusters](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="getting-started"></a>

## Quick start

Install the package in an empty directory.

```sh
npm install ray-typescript
```

Save the worker function as `workloads.mts`.

```ts
export function square(value: number): number {
  return value * value;
}
```

Save the driver as `square.mts` beside it.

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

Run `node --experimental-strip-types square.mts`. Both tasks are submitted before `ray.get` waits for them. The output follows input order, `[ 49, 64 ]`.

## Run the examples

From a source checkout, run `npm ci` and `npm run demo`. The [sample workloads](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/examples/workloads.ts) include a counter, data transformations and a training function.

[Actors](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#actors) · [Placement groups](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#placement-groups) · [Cluster deployment](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#cluster-deployment) · [Data](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#data) · [Serve](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#serve) · [Train](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#train) · [Tune](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#tune)
