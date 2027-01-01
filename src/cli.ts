#!/usr/bin/env node
import { createRequire } from "node:module";
import { readFile } from "node:fs/promises";
import { dirname, resolve } from "node:path";
import { startHead, startWorker } from "./cluster.js";
import { RayRuntime } from "./client.js";
import { InvalidArgumentError } from "./errors.js";
import type { ModuleMap } from "./runtime/execution-node.js";
import type { Resources } from "./protocol.js";

const invokedName = process.argv[1]?.split(/[\\/]/).pop();
const cliName = invokedName === "ray-ts" || invokedName === "ray-typescript"
  ? invokedName
  : "ray";

const help = `Usage:
  ${cliName} head [--host HOST] [--port PORT] [--advertise-host HOST]
              [--modules FILE] [--node-id ID] [--num-cpus N] [--num-gpus N]
              [--resources JSON] [--no-local-node] [--node-timeout-ms N]
              [--max-task-history N]
  ${cliName} worker --head-address URL [--host HOST] [--port PORT]
                [--advertise-host HOST] [--modules FILE] [--node-id ID]
                [--num-cpus N] [--num-gpus N] [--resources JSON]
  ${cliName} status --address URL

Set RAY_TOKEN to a shared token of at least 24 characters. Module files
are listed in a JSON object mapping module names to paths relative to the manifest.

Options:
  -h, --help  Show this help
  --version   Print the installed version

Example:
  ${cliName} head --host 127.0.0.1 --port 6379 --num-cpus 2`;

type Flags = Record<string, string | true>;

function parse(args: string[]): Flags {
  const result: Flags = Object.create(null) as Flags;
  const booleans = new Set(["no-local-node", "help"]);
  const values = new Set([
    "host", "port", "advertise-host", "modules", "node-id", "num-cpus", "num-gpus",
    "resources", "node-timeout-ms", "max-task-history", "head-address", "address",
  ]);
  for (let index = 0; index < args.length; index++) {
    const arg = args[index]!;
    if (!arg.startsWith("--")) throw new InvalidArgumentError(`Unexpected argument ${arg}`);
    const name = arg.slice(2);
    if (Object.hasOwn(result, name)) throw new InvalidArgumentError(`Duplicate option ${arg}`);
    if (booleans.has(name)) result[name] = true;
    else if (values.has(name)) {
      const value = args[++index];
      if (value === undefined || value.startsWith("--")) throw new InvalidArgumentError(`Missing value for ${arg}`);
      result[name] = value;
    } else throw new InvalidArgumentError(`Unknown option ${arg}`);
  }
  return result;
}

function stringFlag(flags: Flags, name: string): string | undefined {
  const value = flags[name];
  return typeof value === "string" ? value : undefined;
}

function numberFlag(flags: Flags, name: string): number | undefined {
  const value = stringFlag(flags, name);
  if (value === undefined) return undefined;
  const parsed = Number(value);
  if (!value.trim() || !Number.isFinite(parsed) || parsed < 0) throw new InvalidArgumentError(`Invalid ${name}`);
  return parsed;
}

async function modulesFlag(flags: Flags): Promise<ModuleMap> {
  const file = stringFlag(flags, "modules");
  if (!file) return {};
  const path = resolve(file);
  const parsed = JSON.parse(await readFile(path, "utf8")) as Record<string, unknown>;
  if (!parsed || Array.isArray(parsed) || typeof parsed !== "object") throw new InvalidArgumentError("Invalid module manifest");
  const modules: ModuleMap = Object.create(null) as ModuleMap;
  for (const [name, location] of Object.entries(parsed)) {
    if (typeof location !== "string") throw new InvalidArgumentError(`Invalid module location for ${name}`);
    modules[name] = location.startsWith("file:") ? location : resolve(dirname(path), location);
  }
  return modules;
}

function resourcesFlag(flags: Flags): Resources | undefined {
  const raw = stringFlag(flags, "resources");
  if (raw === undefined) return undefined;
  const value = JSON.parse(raw) as Resources;
  if (!value || Array.isArray(value) || typeof value !== "object") throw new InvalidArgumentError("Invalid resources");
  return value;
}

function waitForStop(close: () => Promise<void>): void {
  let stopping = false;
  const stop = (): void => {
    if (stopping) return;
    stopping = true;
    void close().then(() => { process.exitCode = 0; }, (error: unknown) => {
      console.error(error instanceof Error ? error.message : String(error));
      process.exitCode = 1;
    });
  };
  process.once("SIGINT", stop);
  process.once("SIGTERM", stop);
}

async function main(): Promise<void> {
  if (process.argv.length === 3 && process.argv[2] === "--version") {
    const { version } = createRequire(import.meta.url)("../package.json") as { version: string };
    console.log(version);
    return;
  }
  const [command, ...args] = process.argv.slice(2);
  if (!command || command === "--help" || command === "-h" || command === "help") {
    console.log(help);
    return;
  }
  if (command !== "head" && command !== "worker" && command !== "status") {
    throw new InvalidArgumentError(`Unknown command ${command}. Run ${cliName} --help for usage.`);
  }
  if (args.length === 1 && args[0] === "-h") {
    console.log(help);
    return;
  }
  const flags = parse(args);
  if (flags.help) { console.log(help); return; }
  const token = process.env.RAY_TOKEN;
  if (!token || token.length < 24) throw new InvalidArgumentError("RAY_TOKEN must contain at least 24 characters");
  if (command === "status") {
    const address = stringFlag(flags, "address");
    if (!address) throw new InvalidArgumentError("status requires --address");
    const runtime = await RayRuntime.connect(address, token);
    try { console.log(JSON.stringify(await runtime.state(), null, 2)); }
    finally { await runtime.close(); }
    return;
  }
  const host = stringFlag(flags, "host");
  const port = numberFlag(flags, "port");
  if (port !== undefined && (!Number.isInteger(port) || port > 65535)) throw new InvalidArgumentError("Invalid port");
  const advertiseHost = stringFlag(flags, "advertise-host");
  const nodeId = stringFlag(flags, "node-id");
  const numCpus = numberFlag(flags, "num-cpus");
  const numGpus = numberFlag(flags, "num-gpus");
  const resources = resourcesFlag(flags);
  const modules = await modulesFlag(flags);
  const common = {
    token, modules,
    ...(host !== undefined ? { host } : {}),
    ...(port !== undefined ? { port } : {}),
    ...(advertiseHost !== undefined ? { advertiseHost } : {}),
    ...(nodeId !== undefined ? { nodeId } : {}),
    ...(numCpus !== undefined ? { numCpus } : {}),
    ...(numGpus !== undefined ? { numGpus } : {}),
    ...(resources !== undefined ? { resources } : {}),
  };
  if (command === "head") {
    const nodeTimeoutMs = numberFlag(flags, "node-timeout-ms");
    const maxTaskHistory = numberFlag(flags, "max-task-history");
    const head = await startHead({
      ...common, includeLocalNode: !flags["no-local-node"],
      ...(nodeTimeoutMs !== undefined ? { nodeTimeoutMs } : {}),
      ...(maxTaskHistory !== undefined ? { maxTaskHistory } : {}),
    });
    console.log(`Head listening at ${head.address}`);
    waitForStop(() => head.close());
  } else {
    const headAddress = stringFlag(flags, "head-address");
    if (!headAddress) throw new InvalidArgumentError("worker requires --head-address");
    const worker = await startWorker({ ...common, headAddress });
    console.log(`Worker ${worker.id} listening at ${worker.address}`);
    waitForStop(() => worker.close());
  }
}

void main().catch((error: unknown) => {
  console.error(error instanceof Error ? error.message : String(error));
  process.exitCode = 1;
});
