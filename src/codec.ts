import { types } from "node:util";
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

// During encoding, copy the input graph and replace each ObjectRef with a marker.
// During decoding, seen starts with marker -> ObjectRef and V8 has already made
// a private copy, so we can restore properties directly on that copy.
function transform(
  value: unknown,
  seen: WeakMap<object, object>,
  encodeRef?: (ref: ObjectRef) => object,
): unknown {
  if (value === null || typeof value !== "object") return value;
  const previous = seen.get(value);
  if (previous) return previous;
  if (encodeRef && value instanceof ObjectRef) {
    const marker = encodeRef(value);
    seen.set(value, marker);
    return marker;
  }

  const prototype = Object.getPrototypeOf(value) as unknown;
  if (Array.isArray(value) || prototype === Object.prototype || prototype === null) {
    return transformProperties(value, seen, encodeRef);
  }
  if (types.isMap(value)) {
    const result = new Map<unknown, unknown>();
    seen.set(value, result);
    for (const [key, item] of value) result.set(transform(key, seen, encodeRef), transform(item, seen, encodeRef));
    return result;
  }
  if (types.isSet(value)) {
    const result = new Set<unknown>();
    seen.set(value, result);
    for (const item of value) result.add(transform(item, seen, encodeRef));
    return result;
  }
  if (types.isNativeError(value)) {
    // V8 serializes an Error's own cause even though it is non-enumerable.
    const cause = Object.getOwnPropertyDescriptor(value, "cause")?.value as unknown;
    if (cause === null || typeof cause !== "object") return value;
    let result = value;
    if (encodeRef) {
      // Only copy fields used by V8. Like cause, message must be a data property.
      result = new Error();
      const message = Object.getOwnPropertyDescriptor(value, "message");
      if (message && "value" in message) Object.defineProperty(result, "message", message);
      Object.assign(result, { name: value.name, stack: value.stack });
    }
    seen.set(value, result);
    result.cause = transform(cause, seen, encodeRef);
    return result;
  }
  if (Object.prototype.toString.call(value) === "[object Object]") {
    return transformProperties(value, seen, encodeRef);
  }
  return value;
}

function transformProperties(
  value: object,
  seen: WeakMap<object, object>,
  encodeRef?: (ref: ObjectRef) => object,
): object {
  const source = value as Record<string, unknown>;
  const copy = encodeRef && (Array.isArray(value) ? new Array(value.length) : {});
  const result = (copy ?? source) as Record<string, unknown>;
  seen.set(value, result);
  for (const key of Object.keys(value)) {
    const item = transform(source[key], seen, encodeRef);
    // Preserve own keys such as __proto__ without invoking inherited setters.
    if (encodeRef && key in result) {
      Object.defineProperty(result, key, { value: item, enumerable: true, writable: true, configurable: true });
    } else {
      result[key] = item;
    }
  }
  return result;
}

export function prepareValue(value: unknown, clusterId?: string): { data: string; accepted: Promise<void[]> } {
  const references: ReferenceMarker[] = [];
  const pending: Promise<void>[] = [];
  let data: string;
  try {
    const packed = transform(value, new WeakMap(), (ref) => {
      if (clusterId !== undefined && ref.clusterId !== clusterId) {
        throw new InvalidArgumentError("Object reference belongs to another cluster");
      }
      const marker = {};
      references.push({ marker, id: ref.id, clusterId: ref.clusterId });
      pending.push(ref.whenAccepted());
      return marker;
    });
    data = serialize({ value: packed, references } satisfies EncodedValue).toString("base64");
  } catch (error) {
    if (error instanceof InvalidArgumentError) throw error;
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
  if (!unpacked.references.length) return unpacked.value as T;
  const seen = new WeakMap<object, object>();
  for (const ref of unpacked.references) {
    if (!ref.marker || typeof ref.marker !== "object") throw new InvalidArgumentError("Invalid object reference");
    seen.set(ref.marker, new ObjectRef(ref.id, ref.clusterId));
  }
  return transform(unpacked.value, seen) as T;
}
