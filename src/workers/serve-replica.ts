import { InvalidArgumentError } from "../errors.js";
import { loadRegisteredExport } from "../runtime/module-registry.js";
import type { WorkDefinition } from "../protocol.js";

export class ServeReplica {
  private readonly ready: Promise<{ fn: Function; instance?: object }>;

  constructor(definition: WorkDefinition, kind: "function" | "class", initArgs: unknown[]) {
    this.ready = (async () => {
      const fn = await loadRegisteredExport(definition);
      return kind === "class" ? { fn, instance: Reflect.construct(fn, initArgs) as object } : { fn };
    })();
    void this.ready.catch(() => {});
  }

  async initialized(): Promise<void> { await this.ready; }

  async invoke(method: string | null, ...args: unknown[]): Promise<unknown> {
    const { fn, instance } = await this.ready;
    if (!instance) {
      if (method !== null) throw new InvalidArgumentError("Function deployments do not expose methods");
      return Reflect.apply(fn, undefined, args) as unknown;
    }
    const name = method ?? "handle";
    if (["constructor", "__proto__", "prototype"].includes(name)) throw new InvalidArgumentError("Invalid deployment method");
    const target = Reflect.get(instance, name) as unknown;
    if (typeof target !== "function") throw new InvalidArgumentError(`Deployment has no method ${name}`);
    return Reflect.apply(target, instance, args) as unknown;
  }
}
