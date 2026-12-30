import { InvalidArgumentError } from "../errors.js";
import type { WorkDefinition } from "../protocol.js";

let modules: Record<string, string> = {};

export function setWorkerModules(value: Record<string, string>): void { modules = value; }

export async function loadRegisteredExport(definition: WorkDefinition): Promise<Function> {
  const location = Object.hasOwn(modules, definition.module) ? modules[definition.module] : undefined;
  if (!location) throw new InvalidArgumentError(`Module ${definition.module} is not registered on this node`);
  const exports = await import(location) as Record<string, unknown>;
  const value = Object.hasOwn(exports, definition.exportName) ? exports[definition.exportName] : undefined;
  if (typeof value !== "function") throw new InvalidArgumentError(`Export ${definition.exportName} is not a function`);
  return value;
}
