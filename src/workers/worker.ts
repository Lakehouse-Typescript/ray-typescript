import { parentPort, workerData } from "node:worker_threads";
import { decode, prepareValue } from "../codec.js";
import { flushWorkerRuntime } from "../client.js";
import { getRuntimeContext, setWorkerConnection, withRuntimeContext } from "../context.js";
import type { WorkerConnection } from "../context.js";
import { InvalidArgumentError, toWireError } from "../errors.js";
import { loadRegisteredExport, setWorkerModules } from "../runtime/module-registry.js";
import type { ActorCreation, ActorInvocation, ExecutionResult, TaskInvocation } from "../protocol.js";

type WorkerInput =
  | { mode: "task"; modules: Record<string, string>; invocation: TaskInvocation }
  | { mode: "actor"; modules: Record<string, string>; creation: ActorCreation };

const input = workerData as WorkerInput & { connection?: WorkerConnection };
setWorkerConnection(input.connection);
setWorkerModules(input.modules);
const port = parentPort!;
let instance: object | undefined;

async function success(value: unknown): Promise<ExecutionResult> {
  const encoded = prepareValue(value, getRuntimeContext()?.clusterId);
  await encoded.accepted;
  await flushWorkerRuntime();
  return { ok: true, value: encoded.data };
}

function failure(error: unknown): ExecutionResult {
  return { ok: false, kind: "application", error: toWireError(error) };
}

async function start(): Promise<void> {
  if (input.mode === "task") {
    const { invocation } = input;
    await withRuntimeContext(invocation.context, async () => {
      try {
        const fn = await loadRegisteredExport(invocation.definition);
        const result = await Reflect.apply(fn, undefined, invocation.args.map((arg) => decode(arg)));
        port.postMessage({ type: "result", result: await success(result) });
      } catch (error) {
        await flushWorkerRuntime().catch(() => {});
        port.postMessage({ type: "result", result: failure(error) });
      }
    });
    return;
  }
  const { creation } = input;
  await withRuntimeContext(creation.context, async () => {
    try {
      const ctor = await loadRegisteredExport(creation.definition);
      instance = Reflect.construct(ctor, creation.args.map((arg) => decode(arg))) as object;
      port.postMessage({ type: "ready", result: await success(undefined) });
    } catch (error) {
      await flushWorkerRuntime().catch(() => {});
      port.postMessage({ type: "ready", result: failure(error) });
    }
  });
}

async function invoke(message: ActorInvocation): Promise<void> {
  await withRuntimeContext(message.context, async () => {
    let result: ExecutionResult;
    try {
      if (!instance || ["constructor", "__proto__", "prototype"].includes(message.method)) {
        throw new InvalidArgumentError(`Invalid actor method ${message.method}`);
      }
      const method = Reflect.get(instance, message.method) as unknown;
      if (typeof method !== "function") throw new InvalidArgumentError(`Actor has no method ${message.method}`);
      result = await success(await Reflect.apply(method, instance, message.args.map((arg) => decode(arg))));
    } catch (error) {
      await flushWorkerRuntime().catch(() => {});
      result = failure(error);
    }
    port.postMessage({ type: "call", id: message.id, result });
  });
}

let queue = start();
port.on("message", (message: ActorInvocation) => {
  if (input.mode === "actor" && input.creation.maxConcurrency > 1) {
    void queue.then(() => invoke(message));
  } else {
    queue = queue.then(() => invoke(message)).catch((error: unknown) => {
      port.postMessage({ type: "call", id: message.id, result: failure(error) });
    });
  }
});
