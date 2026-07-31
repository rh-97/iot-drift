# Implementation plan

Every phase ends with verification, meaningful commits, a short handoff, and explicit
approval before the next phase starts.

## Phase 0 — Repository foundation — complete

- Create the implementation branch.
- Remove generated and obsolete root-level material.
- Preserve useful prototypes under `legacy/`.
- Document architecture, configuration boundaries, and repository layout.

## Phase 1 — Event contracts — complete

- Define versioned telemetry, edge-detection, central-detection, and dead-letter events.
- Require temperature, vibration, and humidity measurements.
- Validate timestamps, identifiers, sequences, feature ranges, and model metadata.
- Unit-test serialization and invalid messages.

## Phase 2 — Single realistic edge node — complete

- Turn the prototype into one independently configured node process.
- Generate realistic signals for the three measurements.
- Keep current detector algorithms behind a small detector factory.
- Produce telemetry and immediate feature-level local decisions.

## Phase 3 — Independent edge containers — complete

- Build one reusable edge image.
- Run four explicitly configured edge services.
- Add an optional fifth service through a Compose profile.
- Prove that one node can restart without stopping the others.

## Phase 4 — Kafka backbone — complete

- Add container-safe Kafka listeners, health checks, durable data, and topic creation.
- Publish keyed telemetry and edge detections reliably.
- Create the dead-letter topic; route malformed input from central ingestion in Phase 5.

## Phase 5 — Central drift processor — complete

- Consume Kafka with Spark Structured Streaming.
- Add event-time windows, watermarks, deduplication, and checkpoints.
- Classify normal, local, global, mixed, and insufficient-data states.
- Publish central decisions continuously.

## Phase 6 — Queryable storage — complete

- Add PostgreSQL/TimescaleDB.
- Persist telemetry summaries, edge detections, central decisions, and experiment data.
- Make writes idempotent and add retention rules.

## Phase 7 — Grafana interface — complete

- Provision data sources and dashboards from repository files.
- Show multivariate telemetry, local detections, central classifications, and health.
- Add drift ground-truth annotations for evaluation views.

## Phase 8 — Reliability validation — complete

- Automate no-drift, local, global, mixed, late-data, dropout, and restart cases.
- Measure accuracy, delay, throughput, lag, resource use, and recovery.

## Deferred work

Advanced central models, broader parameter searches, 8–16 node scale tests, and formal
Kafka-versus-file benchmarking begin only after the realistic baseline is reliable.
