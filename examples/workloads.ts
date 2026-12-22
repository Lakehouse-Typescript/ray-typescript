import type { ServeRequest } from "ray-typescript/serve";
import type { TrainingContext } from "ray-typescript/train";
import type { TrialContext } from "ray-typescript/tune";

export function square(value: number): number {
  return value * value;
}

export class Counter {
  constructor(private value = 0) {}

  increment(amount = 1): number {
    this.value += amount;
    return this.value;
  }
}

export interface Row { group: string; value: number }

export function double(row: Row): Row {
  return { ...row, value: row.value * 2 };
}

export function positive(row: Row): boolean {
  return row.value > 0;
}

export function greet(request: ServeRequest): { message: string; path: string } {
  return { message: "Hello from Ray", path: request.url };
}

export async function train(config: { steps: number }, context: TrainingContext): Promise<number> {
  for (let step = 1; step <= config.steps; step++) {
    await context.report({ loss: 1 / step, rank: context.worldRank },
      context.worldRank === 0 ? { step } : undefined);
  }
  return context.worldRank;
}

export async function objective(config: { rate: number }, context: TrialContext): Promise<void> {
  for (let step = 1; step <= 3; step++) {
    await context.report({ loss: (config.rate - 0.2) ** 2 + 1 / step });
  }
}
