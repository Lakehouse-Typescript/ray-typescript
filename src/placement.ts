import { InvalidArgumentError } from "./errors.js";
import { adjust, fits } from "./resources.js";
import type { PlacementGroupOptions, PlacementStrategy, Resources } from "./protocol.js";

export function validatePlacement(bundles: Resources[], options: PlacementGroupOptions): void {
  if (!Array.isArray(bundles) || !bundles.length || bundles.length > 256) {
    throw new InvalidArgumentError("A placement group requires between 1 and 256 bundles");
  }
  for (const bundle of bundles) {
    if (!bundle || typeof bundle !== "object" || !Object.values(bundle).some((value) => value > 0) ||
        Object.entries(bundle).some(([key, value]) => !key || ["__proto__", "constructor", "prototype"].includes(key) ||
          !Number.isFinite(value) || value < 0)) {
      throw new InvalidArgumentError("Each bundle must contain positive resources");
    }
  }
  if (options.strategy && !["PACK", "SPREAD", "STRICT_PACK", "STRICT_SPREAD"].includes(options.strategy)) {
    throw new InvalidArgumentError("Invalid placement strategy");
  }
  if (options.name !== undefined && !options.name.trim()) throw new InvalidArgumentError("Placement group name must be nonempty");
  if (options.namespace !== undefined && !options.namespace.trim()) throw new InvalidArgumentError("Namespace must be nonempty");
}

export interface PlacementCandidate { id: string; available: Resources }

export function placeBundles(
  bundles: Resources[],
  candidates: PlacementCandidate[],
  fixed: (string | undefined)[],
  strategy: PlacementStrategy,
): string[] | undefined {
  const nodes = candidates.map((node) => ({ id: node.id, available: { ...node.available } }));
  const assignments = [...fixed];
  const counts = new Map<string, number>();
  for (const id of fixed) if (id) counts.set(id, (counts.get(id) ?? 0) + 1);
  const missing = bundles.map((_, index) => index).filter((index) => !fixed[index])
    .sort((a, b) => Object.keys(bundles[b]!).length - Object.keys(bundles[a]!).length ||
      Object.values(bundles[b]!).reduce((sum, value) => sum + value, 0) -
      Object.values(bundles[a]!).reduce((sum, value) => sum + value, 0));
  let visits = 0;
  function search(position: number): boolean {
    if (position === missing.length) return true;
    if (++visits > 250_000) return false;
    const index = missing[position]!;
    const bundle = bundles[index]!;
    const used = [...counts.keys()];
    const eligible = nodes.filter((node) => fits(node.available, bundle) &&
      (strategy !== "STRICT_SPREAD" || !counts.has(node.id)) &&
      (strategy !== "STRICT_PACK" || !used.length || used[0] === node.id));
    eligible.sort((a, b) => {
      const ca = counts.get(a.id) ?? 0;
      const cb = counts.get(b.id) ?? 0;
      return strategy === "SPREAD" || strategy === "STRICT_SPREAD" ? ca - cb : cb - ca;
    });
    const seen = new Set<string>();
    for (const node of eligible) {
      const signature = JSON.stringify([Object.entries(node.available).sort(), counts.has(node.id)]);
      if (seen.has(signature)) continue;
      seen.add(signature);
      assignments[index] = node.id;
      counts.set(node.id, (counts.get(node.id) ?? 0) + 1);
      adjust(node.available, bundle, -1);
      if (search(position + 1)) return true;
      adjust(node.available, bundle, 1);
      const count = counts.get(node.id)! - 1;
      if (count) counts.set(node.id, count); else counts.delete(node.id);
      assignments[index] = undefined;
    }
    return false;
  }
  return search(0) ? assignments as string[] : undefined;
}
