# Roadmap

## Distributed runtime

- [x] Run typed remote tasks and stateful actors in Node.js workers.
- [x] Resolve object dependencies and preserve nested references.
- [x] Schedule logical resources and atomic placement groups.
- [x] Support named actors, namespaces, retries, cancellation, and worker recovery.
- [x] Connect multiple processes through authenticated cluster endpoints.
- [x] Expose cluster state and a command-line interface.
- [ ] Add a durable control plane and distributed object ownership.
- [ ] Add a bridge for interoperability with upstream Ray clusters.
- [ ] Add cloud autoscaling and deployment integrations.
- [ ] Add a dashboard and metrics export.

## Data

- [x] Build lazy block transformations and repartitioning.
- [x] Read JSON Lines, CSV, and Parquet.
- [x] Write JSON Lines and Parquet.
- [x] Support sorting and grouped numeric aggregation.
- [ ] Add distributed shuffle, joins, and streaming execution.
- [ ] Add cloud storage connectors and more file formats.

## Serve

- [x] Deploy functions and classes as actor replicas.
- [x] Route HTTP requests and scale replicas.
- [ ] Add autoscaling, health checks, and graceful draining.
- [ ] Add deployment graphs and a persistent controller.

## Train

- [x] Run synchronized workers with placement groups.
- [x] Report metrics and restore checkpoints across retries.
- [ ] Add framework-specific distributed training integrations.
- [ ] Add durable experiment recovery.

## Tune

- [x] Run grid and seeded random searches.
- [x] Track metrics, checkpoints, and trial results.
- [x] Support asynchronous successive halving.
- [ ] Add search algorithm integrations and persisted experiment state.
