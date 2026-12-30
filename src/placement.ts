import { InvalidArgumentError } from "./errors.js";
import { adjust, fits } from "./runtime/resources.js";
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

// STRICT_SPREAD is a bipartite matching problem: each node can take at
// most one bundle. Surviving reservations are outside the matching.
function strictSpread(
  bundles: Resources[],
  candidates: PlacementCandidate[],
  fixed: (string | undefined)[],
  missing: number[],
): string[] | undefined {
  const reserved = new Set(fixed);
  const free = new Set(candidates.filter((node) => !reserved.has(node.id)));
  if (free.size < missing.length) return undefined;
  const owners = new Map<PlacementCandidate, number>();
  const alternatives: PlacementCandidate[][] = [];

  function assign(index: number, seen: Set<PlacementCandidate>): boolean {
    let choices = alternatives[index];
    if (!choices) {
      const bundle = bundles[index]!;
      for (const node of free) {
        if (!fits(node.available, bundle)) continue;
        free.delete(node);
        owners.set(node, index);
        return true;
      }
      // The free set only shrinks. Once no free node fits, these are
      // all possible matches for this bundle for the rest of this pass.
      choices = [...owners.keys()].filter((node) => fits(node.available, bundle));
      alternatives[index] = choices;
    }
    // Follow an augmenting path to a free node. Only change owners if
    // the displaced bundle can be placed elsewhere.
    for (const node of choices) {
      if (seen.has(node)) continue;
      seen.add(node);
      if (assign(owners.get(node)!, seen)) {
        owners.set(node, index);
        return true;
      }
    }
    return false;
  }

  for (const index of missing) {
    if (!assign(index, new Set())) return undefined;
  }
  const assignments = [...fixed];
  for (const [node, index] of owners) assignments[index] = node.id;
  return assignments as string[];
}

export function placeBundles(
  bundles: Resources[],
  candidates: PlacementCandidate[],
  fixed: (string | undefined)[],
  strategy: PlacementStrategy,
): string[] | undefined {
  const missing = bundles.map((_, index) => index).filter((index) => !fixed[index])
    .sort((a, b) => Object.keys(bundles[b]!).length - Object.keys(bundles[a]!).length ||
      Object.values(bundles[b]!).reduce((sum, value) => sum + value, 0) -
      Object.values(bundles[a]!).reduce((sum, value) => sum + value, 0));
  if (strategy === "STRICT_SPREAD") return strictSpread(bundles, candidates, fixed, missing);

  const nodes = candidates.map((node) => ({ id: node.id, available: { ...node.available } }));
  const assignments = [...fixed];
  const counts = new Map<string, number>();
  for (const id of fixed) if (id) counts.set(id, (counts.get(id) ?? 0) + 1);
  let visits = 0;
  function search(position: number): boolean {
    if (position === missing.length) return true;
    if (++visits > 250_000) return false;
    const index = missing[position]!;
    const bundle = bundles[index]!;
    const used = [...counts.keys()];
    const eligible = nodes.filter((node) => fits(node.available, bundle) &&
      (strategy !== "STRICT_PACK" || !used.length || used[0] === node.id));
    eligible.sort((a, b) => {
      const ca = counts.get(a.id) ?? 0;
      const cb = counts.get(b.id) ?? 0;
      return strategy === "SPREAD" ? ca - cb : cb - ca;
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
