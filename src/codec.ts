import { deserialize, serialize } from "node:v8";
import { InvalidArgumentError } from "./errors.js";
import { ObjectRef } from "./object-ref.js";

interface ReferenceMarker {
  marker: object;
  id: string;
  clusterId: string;
}

interface EncodedValue {
  value: unknown;
  references: ReferenceMarker[];
}

function transform(
  value: unknown,
  seen: WeakMap<object, unknown>,
  replace: (item: object) => { found: boolean; value?: unknown },
): unknown {
  if (value === null || typeof value !== "object") return value;
  const replacement = replace(value);
  if (replacement.found) return replacement.value;
  if (seen.has(value)) return seen.get(value);
  if (Array.isArray(value)) {
    const result: unknown[] = new Array(value.length);
    seen.set(value, result);
    for (const key of Object.keys(value)) {
      Object.defineProperty(result, key, {
        value: transform((value as unknown as Record<string, unknown>)[key], seen, replace),
        enumerable: true, writable: true, configurable: true,
      });
    }
    return result;
  }
  if (value instanceof Map) {
    const result = new Map<unknown, unknown>();
    seen.set(value, result);
    for (const [key, item] of value) result.set(transform(key, seen, replace), transform(item, seen, replace));
    return result;
  }
  if (value instanceof Set) {
    const result = new Set<unknown>();
    seen.set(value, result);
    for (const item of value) result.add(transform(item, seen, replace));
    return result;
  }
  if (Object.prototype.toString.call(value) === "[object Object]") {
    const result: Record<string, unknown> = {};
    seen.set(value, result);
    for (const key of Object.keys(value)) {
      Object.defineProperty(result, key, {
        value: transform((value as Record<string, unknown>)[key], seen, replace),
        enumerable: true, writable: true, configurable: true,
      });
    }
    return result;
  }
  return value;
}

export function prepareValue(value: unknown, clusterId?: string): { data: string; accepted: Promise<void[]> } {
  const references: ReferenceMarker[] = [];
  const pending: Promise<void>[] = [];
  const markers = new WeakMap<ObjectRef<unknown>, object>();
  const packed = transform(value, new WeakMap(), (item) => {
    if (!(item instanceof ObjectRef)) return { found: false };
    if (clusterId !== undefined && item.clusterId !== clusterId) {
      throw new InvalidArgumentError("Object reference belongs to another cluster");
    }
    let marker = markers.get(item);
    if (!marker) {
      marker = {};
      markers.set(item, marker);
      references.push({ marker, id: item.id, clusterId: item.clusterId });
      pending.push(item.whenAccepted());
    }
    return { found: true, value: marker };
  });
  let data: string;
  try {
    data = serialize({ value: packed, references } satisfies EncodedValue).toString("base64");
  } catch (error) {
    throw new InvalidArgumentError(`Value cannot be serialized ${error instanceof Error ? error.message : String(error)}`);
  }
  const accepted = Promise.all(pending);
  void accepted.catch(() => {});
  return { data, accepted };
}

export function encode(value: unknown): string {
  return prepareValue(value).data;
}

export function decode<T = unknown>(value: string): T {
  let unpacked: EncodedValue;
  try {
    unpacked = deserialize(Buffer.from(value, "base64")) as EncodedValue;
    if (!unpacked || !Array.isArray(unpacked.references)) throw new Error("Invalid envelope");
  } catch {
    throw new InvalidArgumentError("Invalid serialized value");
  }
  const markers = new WeakMap<object, ObjectRef<unknown>>();
  for (const ref of unpacked.references) {
    if (!ref.marker || typeof ref.marker !== "object") throw new InvalidArgumentError("Invalid object reference");
    markers.set(ref.marker, new ObjectRef(ref.id, ref.clusterId));
  }
  return transform(unpacked.value, new WeakMap(), (item) => {
    const ref = markers.get(item);
    return ref ? { found: true, value: ref } : { found: false };
  }) as T;
}
