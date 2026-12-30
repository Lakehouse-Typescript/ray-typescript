import type { TaskOptions } from "../protocol.js";

interface Entry<T> {
  task: T;
  key: string;
  order: number;
  previous: Entry<T> | undefined;
  next: Entry<T> | undefined;
}

function placementKey(module: string, options: TaskOptions): string {
  // Match the inputs to selectNode. Retries, function names and arguments
  // have no effect on whether a node can run the job.
  const custom = Object.entries(options.resources ?? {}).sort(([a], [b]) => a < b ? -1 : a > b ? 1 : 0);
  return JSON.stringify([
    module, options.nodeId, options.softNodeAffinity ?? false, options.placementGroupId,
    options.bundleIndex ?? -1, options.numCpus ?? 1, options.numGpus ?? 0, custom,
  ]);
}

// One FIFO per distinct placement request. A blocked head rules out its
// whole queue for this pass because dispatching work only consumes resources.
export class PendingTasks<T> {
  private readonly first = new Map<string, Entry<T>>();
  private readonly last = new Map<string, Entry<T>>();
  private readonly entries = new Map<T, Entry<T>>();
  private order = 0;

  add(task: T, module: string, options: TaskOptions): boolean {
    const key = placementKey(module, options);
    const previous = this.last.get(key);
    const entry = { task, key, order: this.order++, previous, next: undefined };
    this.entries.set(task, entry);
    if (previous) previous.next = entry;
    else this.first.set(key, entry);
    this.last.set(key, entry);
    return !previous;
  }

  delete(task: T): void {
    const entry = this.entries.get(task);
    if (!entry) return;
    const { key, previous, next } = entry;
    if (previous) previous.next = next;
    else if (next) this.first.set(key, next);
    else this.first.delete(key);
    if (next) next.previous = previous;
    else if (previous) this.last.set(key, previous);
    else this.last.delete(key);
    this.entries.delete(task);
  }

  drain(start: (task: T) => boolean): void {
    // Merge the queues in ready order. Only the root of this min-heap
    // changes when a task starts or a queue is skipped.
    const heads = Array.from(this.first.values()).sort((a, b) => a.order - b.order);
    while (heads.length) {
      const head = heads[0]!;
      const started = start(head.task);
      if (started) this.delete(head.task);
      if (started && head.next) heads[0] = head.next;
      else {
        const last = heads.pop()!;
        if (!heads.length) break;
        heads[0] = last;
      }
      let parent = 0;
      while (2 * parent + 1 < heads.length) {
        let child = 2 * parent + 1;
        if (child + 1 < heads.length && heads[child + 1]!.order < heads[child]!.order) child++;
        if (heads[parent]!.order <= heads[child]!.order) break;
        [heads[parent], heads[child]] = [heads[child]!, heads[parent]!];
        parent = child;
      }
    }
  }
}
