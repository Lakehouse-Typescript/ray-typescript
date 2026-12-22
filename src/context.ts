import { AsyncLocalStorage } from "node:async_hooks";
import type { RuntimeContext } from "./protocol.js";

export interface WorkerConnection { address: string; token: string }

const current = new AsyncLocalStorage<RuntimeContext>();
let connection: WorkerConnection | undefined;

export function setWorkerConnection(value: WorkerConnection | undefined): void { connection = value; }

export function getWorkerConnection(): WorkerConnection | undefined { return connection; }

export function withRuntimeContext<T>(context: RuntimeContext, operation: () => T): T {
  return current.run(context, operation);
}

export function getRuntimeContext(): Readonly<RuntimeContext> | undefined {
  const context = current.getStore();
  return context ? { ...context } : undefined;
}
