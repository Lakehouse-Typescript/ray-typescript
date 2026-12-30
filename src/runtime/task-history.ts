import { InvalidArgumentError } from "../errors.js";
import type { TaskState } from "../protocol.js";

function snapshot(task: TaskState): TaskState {
  return {
    id: task.id, state: task.state, attempt: task.attempt,
    ...(task.nodeId ? { nodeId: task.nodeId } : {}),
    ...(task.actorId ? { actorId: task.actorId } : {}),
  };
}

export class TaskHistory {
  private readonly records = new Map<string, TaskState>();
  private readonly completed: string[] = [];
  private next = 0;

  constructor(private readonly limit?: number) {
    if (limit !== undefined && (!Number.isSafeInteger(limit) || limit < 0)) {
      throw new InvalidArgumentError("maxTaskHistory must be a nonnegative safe integer");
    }
  }

  track(task: TaskState): void {
    this.records.set(task.id, task);
  }

  finish(task: TaskState): void {
    if (this.limit === 0) {
      this.records.delete(task.id);
      return;
    }
    // Replace the live job in place so state stays in submission order without
    // keeping its arguments, worker, abort controller or resource reservations.
    this.records.set(task.id, snapshot(task));
    if (this.limit === undefined) return;

    // Only completions enter the ring. A slow task cannot be evicted.
    const oldest = this.completed[this.next];
    if (oldest !== undefined) this.records.delete(oldest);
    this.completed[this.next] = task.id;
    this.next = (this.next + 1) % this.limit;
  }

  list(): TaskState[] {
    return Array.from(this.records.values(), snapshot);
  }
}
