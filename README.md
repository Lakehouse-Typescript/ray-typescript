# Ray TypeScript - Run tasks and stateful actors across Node.js workers

Run tasks in parallel on Node.js workers. An actor can keep a running count across calls. The same worker modules run locally or on a cluster that uses the Ray TypeScript protocol.

Node.js 22.15+ · [`ray-typescript` on npm](https://www.npmjs.com/package/ray-typescript) · [Quick start](#quick-start) · [Install from source](#install-from-source) · [CLI](#command-line) · [Features](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/FEATURES.md) · [Tasks, actors and clusters](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md) · [Ecosystem](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs) · [Apache 2.0](LICENSE)

<a id="getting-started"></a>

## Quick start

Start in an empty directory. You’ll need two files, one for the worker and one to submit the tasks.

```sh
npm install ray-typescript
```

Save the worker function as `workloads.mts`.

```ts
export function square(value: number): number {
  return value * value;
}
```

Next to it, create `square.mts`. It starts a local runtime with two CPU slots and submits both tasks before waiting for either result.

```ts
import { init, type ModuleMap } from "ray-typescript";

type Workers = { demo: typeof import("./workloads.mts") };
const ray = await init({
  numCpus: 2,
  modules: { demo: new URL("./workloads.mts", import.meta.url) } satisfies ModuleMap<Workers>,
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

Run `square.mts` from that directory.

```sh
node --experimental-strip-types square.mts
```

The output is `[ 49, 64 ]`. Even if the second task finishes first, `ray.get` returns the squares in the order you requested them.

## Run the examples

From a source checkout, run `npm ci` and `npm run demo`. The [sample workloads](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/examples/workloads.ts) include a counter, data transformations and a training function.

## Command line

Run `npx ray --help` to see available options. Run `npx ray --version` to check the installed version.

Use `head` to start a cluster and set `--num-cpus` to the number of worker slots you want to try. The [CSV example](https://github.com/Lakehouse-Typescript/lakehouse-ecosystem-docs/blob/main/docs/guides/independent-packages.md#check-csv-data) reads multiline records and keeps large identifiers intact.

[Actors](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#actors) · [Placement groups](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#placement-groups) · [Cluster deployment](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#cluster-deployment) · [Data](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#data) · [Serve](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#serve) · [Train](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#train) · [Tune](https://github.com/Lakehouse-Typescript/ray-typescript/blob/main/GUIDE.md#tune)

## Install from source

### Run the local CLI

After `npm install` and `npm run build` in the repository root, use these commands to see the options and version for `ray`.

```sh
npm run --silent cli -- --help
npm run --silent cli -- --version
```

### Test the npm archive

Pack the checkout and install the archive in a temporary project. The final command prints the version of `ray` from that project.

```sh
npm install
app=$(mktemp -d)
npm pack --silent --pack-destination "$app"
npm --prefix "$app" install "$app"/*.tgz
"$app/node_modules/.bin/ray" --version
```
