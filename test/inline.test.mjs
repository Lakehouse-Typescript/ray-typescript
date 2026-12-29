import assert from "node:assert/strict";
import { execFile } from "node:child_process";
import { test } from "node:test";
import { promisify } from "node:util";

const program = `
  import { init } from "ray-typescript";
  const modules = { work: new URL(${JSON.stringify(new URL("./fixtures/workloads.mjs", import.meta.url).href)}) };
  const ray = await init({ modules, numCpus: 2 });
  try {
    const counter = ray.actor("work", "Counter").remote(40);
    const result = await ray.get(counter.increment.remote(2));
    const flags = await ray.get(ray.task("work", "workerArguments").remote());
    console.log(JSON.stringify([result, flags]));
  } finally {
    await ray.close();
  }
`;

for (const flags of [["--input-type=module"], ["--input-type", "module"]]) {
  test("inline drivers start actor and task workers with " + flags.join(" "), async () => {
    const { stdout } = await promisify(execFile)(process.execPath, [
      ...flags, "--conditions=ray-test", "--eval", program,
    ], { cwd: new URL("../", import.meta.url), timeout: 20000 });
    const [result, workerArgs] = JSON.parse(stdout);
    assert.equal(result, 42);
    assert.ok(workerArgs.includes("--conditions=ray-test"));
    assert.ok(workerArgs.every(arg => !arg.startsWith("--input-type")));
  });
}
