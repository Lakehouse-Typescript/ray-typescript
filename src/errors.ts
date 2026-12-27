export type ErrorCode =
  | "RAY_ERROR"
  | "INVALID_ARGUMENT"
  | "OBJECT_NOT_FOUND"
  | "GET_TIMEOUT"
  | "TASK_EXECUTION"
  | "TASK_CANCELLED"
  | "ACTOR_DIED"
  | "WORKER_CRASHED"
  | "NODE_LOST"
  | "UNAVAILABLE";

export interface WireError {
  code: ErrorCode;
  name: string;
  message: string;
  stack?: string;
  cause?: WireError;
}

export class RayError extends Error {
  readonly code: ErrorCode;
  constructor(code: ErrorCode, message: string, options?: ErrorOptions) {
    super(message, options);
    this.name = new.target.name;
    this.code = code;
  }
}

export class InvalidArgumentError extends RayError {
  constructor(message: string) { super("INVALID_ARGUMENT", message); }
}
export class ObjectNotFoundError extends RayError {
  constructor(message: string) { super("OBJECT_NOT_FOUND", message); }
}
export class GetTimeoutError extends RayError {
  constructor(message: string) { super("GET_TIMEOUT", message); }
}
export class TaskExecutionError extends RayError {
  constructor(message: string, options?: ErrorOptions) { super("TASK_EXECUTION", message, options); }
}
export class TaskCancelledError extends RayError {
  constructor(message: string) { super("TASK_CANCELLED", message); }
}
export class ActorDiedError extends RayError {
  constructor(message: string, options?: ErrorOptions) { super("ACTOR_DIED", message, options); }
}
export class WorkerCrashedError extends RayError {
  constructor(message: string) { super("WORKER_CRASHED", message); }
}
export class NodeLostError extends RayError {
  constructor(message: string) { super("NODE_LOST", message); }
}
export class UnavailableError extends RayError {
  constructor(message: string, options?: ErrorOptions) { super("UNAVAILABLE", message, options); }
}

export function toWireError(error: unknown, depth = 0): WireError {
  if (!(error instanceof Error)) return { code: "RAY_ERROR", name: "Error", message: String(error) };
  const result: WireError = {
    code: error instanceof RayError ? error.code : "RAY_ERROR",
    name: error.name,
    message: error.message,
  };
  if (error.stack !== undefined) result.stack = error.stack;
  if (depth < 3 && error.cause !== undefined) result.cause = toWireError(error.cause, depth + 1);
  return result;
}

export function fromWireError(error: WireError): Error {
  const cause = error.cause ? { cause: fromWireError(error.cause) } : undefined;
  let result: Error;
  switch (error.code) {
    case "INVALID_ARGUMENT": result = new InvalidArgumentError(error.message); break;
    case "OBJECT_NOT_FOUND": result = new ObjectNotFoundError(error.message); break;
    case "GET_TIMEOUT": result = new GetTimeoutError(error.message); break;
    case "TASK_EXECUTION": result = new TaskExecutionError(error.message, cause); break;
    case "TASK_CANCELLED": result = new TaskCancelledError(error.message); break;
    case "ACTOR_DIED": result = new ActorDiedError(error.message, cause); break;
    case "WORKER_CRASHED": result = new WorkerCrashedError(error.message); break;
    case "NODE_LOST": result = new NodeLostError(error.message); break;
    case "UNAVAILABLE": result = new UnavailableError(error.message, cause); break;
    default: result = new RayError("RAY_ERROR", error.message, cause);
  }
  if (error.stack) result.stack = error.stack;
  return result;
}

/** Match RayError and optionally narrow its code. */
export function isRayError<
  Value extends RayError['code'],
>(
  error: unknown, code: Value, ...others: Value[]
): error is RayError & { readonly code: Value };
export function isRayError(
  error: unknown, ...codes: RayError['code'][]
): error is RayError;
export function isRayError(
  error: unknown, ...codes: RayError['code'][]
): error is RayError {
  return error instanceof RayError &&
    (codes.length === 0 || codes.includes(error.code));
}
