// Run `npm run demo` from the repository root.

import { init, type ModuleMap } from "ray-typescript";
import { fromItems } from "ray-typescript/data";
import { Serve } from "ray-typescript/serve";
import { Trainer } from "ray-typescript/train";
import { gridSearch, Tuner } from "ray-typescript/tune";
import type { Counter, Row } from "./workloads.js";

type Workers = { demo: typeof import("./workloads.js") };
const ray = await init({
  numCpus: 2,
  modules: { demo: new URL("./workloads.js", import.meta.url) } satisfies ModuleMap<Workers>,
});

try {
  const squareTask = ray.tasks<Workers>()("demo", "square");
  console.log("Square", await ray.get(squareTask.remote(7)));

  const counter = ray.actor<typeof Counter>("demo", "Counter").remote(10);
  console.log("Counter", await ray.get(counter.increment.remote(2)));
  await counter.$kill();

  const data = fromItems<Row>(ray, [
    { group: "a", value: 1 },
    { group: "b", value: -1 },
    { group: "a", value: 3 },
  ], { parallelism: 2 });
  console.log("Rows", await data.map<Row>("demo", "double").filter("demo", "positive").takeAll());

  const serve = new Serve(ray);
  try {
    await serve.deploy("greet", { module: "demo", exportName: "greet", kind: "function" });
    const address = await serve.listen();
    console.log("Serve", await (await fetch(`${address}/greet`)).json());
  } finally { await serve.close(); }

  const training = await new Trainer(ray, { scaling: { numWorkers: 2 } })
    .fit<number>("demo", "train", { steps: 2 });
  console.log("Training", training.results, training.checkpoint);

  const trials = await new Tuner(ray, { metric: "loss", mode: "min", maxConcurrent: 2 })
    .fit("demo", "objective", { rate: gridSearch(0.1, 0.2, 0.3) });
  console.log("Best trial", trials.getBestResult().config);
} finally { await ray.close(); }
