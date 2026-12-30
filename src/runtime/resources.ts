import { availableParallelism } from "node:os";
import { InvalidArgumentError } from "../errors.js";
import type { ActorOptions, ResourceOptions, Resources, TaskOptions } from "../protocol.js";

function amount(value: number, name: string): number {
  if (!Number.isFinite(value) || value < 0) throw new InvalidArgumentError(`${name} must be finite and nonnegative`);
  return value;
}

export function nodeResources(options: ResourceOptions = {}): Resources {
  return requiredResources(options, Math.max(1, availableParallelism()), 0);
}

export function requiredResources(options: ResourceOptions, defaultCpu: number, defaultGpu = 0): Resources {
  const result: Resources = Object.create(null) as Resources;
  result.CPU = amount(options.numCpus ?? defaultCpu, "numCpus");
  result.GPU = amount(options.numGpus ?? defaultGpu, "numGpus");
  for (const [key, value] of Object.entries(options.resources ?? {})) {
    if (!key || key === "CPU" || key === "GPU" || key === "__proto__" || key === "constructor" || key === "prototype") {
      throw new InvalidArgumentError(`Invalid custom resource name ${key}`);
    }
    result[key] = amount(value, key);
  }
  return result;
}

export function validateTaskOptions(options: TaskOptions): void {
  requiredResources(options, 1);
  validateRetries(options.maxRetries ?? 3, "maxRetries");
  validatePlacementOptions(options);
}

export function validateActorOptions(options: ActorOptions): void {
  requiredResources(options, 1);
  validateRetries(options.maxRestarts ?? 0, "maxRestarts");
  validateRetries(options.maxTaskRetries ?? 0, "maxTaskRetries");
  if (options.maxConcurrency !== undefined && (!Number.isSafeInteger(options.maxConcurrency) || options.maxConcurrency < 1)) {
    throw new InvalidArgumentError("maxConcurrency must be a positive integer");
  }
  if (options.name !== undefined && !options.name.trim()) throw new InvalidArgumentError("Actor name must be nonempty");
  if (options.namespace !== undefined && !options.namespace.trim()) throw new InvalidArgumentError("Namespace must be nonempty");
  validatePlacementOptions(options);
}

function validatePlacementOptions(options: ResourceOptions): void {
  if (options.softNodeAffinity && !options.nodeId) throw new InvalidArgumentError("softNodeAffinity requires nodeId");
  if (options.placementGroupId && options.nodeId) throw new InvalidArgumentError("Node affinity cannot be combined with a placement group");
  if (options.captureChildTasks && !options.placementGroupId) {
    throw new InvalidArgumentError("captureChildTasks requires a placement group");
  }
  if (options.bundleIndex !== undefined &&
      (!options.placementGroupId || !Number.isSafeInteger(options.bundleIndex) || options.bundleIndex < -1)) {
    throw new InvalidArgumentError("bundleIndex requires a placement group and must be -1 or a nonnegative integer");
  }
}

function validateRetries(value: number, name: string): void {
  if (!Number.isInteger(value) || value < -1) throw new InvalidArgumentError(`${name} must be -1 or a nonnegative integer`);
}

export function fits(available: Resources, required: Resources): boolean {
  return Object.entries(required).every(([key, value]) => (available[key] ?? 0) + 1e-9 >= value);
}

export function adjust(available: Resources, required: Resources, direction: 1 | -1): void {
  for (const [key, value] of Object.entries(required)) {
    available[key] = Math.max(0, (available[key] ?? 0) + direction * value);
  }
}
