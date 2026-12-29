import { isMainThread } from "node:worker_threads";

export function embeddings(rows) {
  if (isMainThread || !rows.every((row) => row instanceof Float32Array)) throw new Error("Expected typed worker rows");
  return rows.map(([x, y]) => Float64Array.of(x, y, x - y));
}
