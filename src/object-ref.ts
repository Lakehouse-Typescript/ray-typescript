export const objectRefBrand = Symbol.for("ray-typescript.object-ref");

export class ObjectRef<T = unknown> {
  declare private readonly valueType: T;
  readonly [objectRefBrand] = true;
  constructor(
    readonly id: string,
    readonly clusterId: string,
    private readonly accepted: Promise<void> = Promise.resolve(),
  ) {}
  /** @internal */
  whenAccepted(): Promise<void> { return this.accepted; }
}
