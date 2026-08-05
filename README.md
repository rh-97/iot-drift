# Realistic IoT Drift Pipeline

This project is being rebuilt as an understandable, containerized edge-to-central
streaming system. Four independent IoT edge nodes will generate multivariate
telemetry, evaluate drift locally, publish through Kafka, and feed a central processor
that distinguishes local, global, and mixed drift. PostgreSQL/TimescaleDB will serve
the results to a provisioned Grafana dashboard.

## Current status

Phases 0 through 8 are complete: the repository foundation, event contracts, edge-node
application, four-node Compose topology, persistent Kafka backbone, Spark central
processor, and queryable TimescaleDB storage are in place. The central service combines
telemetry with the local drift decisions already published by every edge node, while a
separate storage consumer materializes all five event types for a provisioned Grafana
dashboard and later analysis. A repeatable reliability runner verifies delivery for
four ground-truth scenarios plus dropout, malformed and late records, and Kafka restart
recovery. Model classifications are recorded as experimental outputs rather than
conditions for pipeline success.

## The three sensor features

Every node will publish three actual measurements rather than treating metadata as
features:

- `temperature_c` — inertial thermal response, environmental forcing, and disturbances
- `vibration_rms` — load-dependent equipment motion, bursts, and sensor noise
- `humidity_pct` — bounded, slow environmental and operational response

The existing ADWIN, Page-Hinkley, and KSWIN algorithms will remain available. The
first working pipeline will use ADWIN by default and run one detector per feature.
The proposed neural mode adds a small multivariate edge VAE and central temporal node
attention while preserving the baseline as the default. See
[docs/proposed-neural-design.md](docs/proposed-neural-design.md).
The paired evaluation protocol and exact M3 commands are in
[docs/experimental-methodology.md](docs/experimental-methodology.md).
The assisting agent on the M3 should follow
[docs/m3-experiment-runbook.md](docs/m3-experiment-runbook.md) exactly.

## Repository map

```text
.
├── apps/                    Active edge and central applications
├── config/                  Human-readable node and scenario configuration
├── contracts/               Versioned Kafka event schemas and examples
├── docs/                    Architecture and phased implementation notes
├── infrastructure/          Docker, Kafka, database, and Grafana configuration
├── legacy/                  Preserved prototypes; not part of the new runtime
└── tests/                   Unit, integration, and end-to-end tests
```

Start with [docs/architecture.md](docs/architecture.md), then follow
[docs/implementation-plan.md](docs/implementation-plan.md).

## Host-side contract tests

Runtime packages will be installed in Docker images. The small host-side contract test
suite uses the requested Conda environment:

```bash
conda env update --file environment.yml
conda activate iot-drift
python -m unittest discover -s tests -p 'test_*.py' -v
```

## Run the edge topology

Build and start four independent nodes:

```bash
docker compose up --detach --build
docker compose ps
```

The running containers have explicit, recognizable names:

- `iot-kafka-broker`
- `iot-kafka-topic-init`
- `iot-central-processor`
- `iot-timescaledb`
- `iot-storage-writer`
- `iot-grafana-dashboard`
- `iot-edge-node-1` through `iot-edge-node-4`
- `iot-edge-node-5` when the optional profile is enabled

Follow one node’s lifecycle output:

```bash
docker compose logs --follow edge-1
```

Run a short local-drift scenario by placing overrides in `.env`, or directly:

```bash
SCENARIO=local DRIFT_START_SECONDS=10 docker compose up --detach --force-recreate
```

Run the proposed model path with a distinct experiment ID:

```bash
EXPERIMENT_ID=neural-001 EDGE_MODEL=vae CENTRAL_MODEL=attention \
  docker compose up --detach --build
```

Preview the reproducible experiment matrix without starting Docker:

```bash
python3 scripts/run_experiments.py --matrix config/experiments/smoke.json --dry-run
```

## Run the final M3 study

The final study has a small staged interface. From the Python 3.11 Conda environment:

```bash
python scripts/run_m3_study.py verify
python scripts/run_m3_study.py smoke
python scripts/run_m3_study.py final
```

The final command runs the frozen 90-case core matrix and 15 ablations, then creates
CSV/Markdown tables, PNG/PDF figures, and
`results/iot-drift-final-results.tar.gz`. Reports can be regenerated offline with:

```bash
python scripts/run_m3_study.py report
```

See [docs/results-and-reporting.md](docs/results-and-reporting.md) for the artifact map
and interpretation rules.

Enable the optional fifth node with a consistent topology size:

```bash
EXPECTED_NODES=5 docker compose --profile five-nodes up --detach
```

Stop the topology:

```bash
docker compose down
```

Kafka is available to host tools at `localhost:9092`. Containers use the internal
`kafka:19092` listener. The broker stores its log in the named `iot-kafka-data` volume,
so a normal `docker compose down` does not delete streamed data.

Five topics are created automatically: `sensor.telemetry`, `drift.edge.v2`,
`drift.central`, `experiment.ground_truth`, and `pipeline.dlq`. Telemetry and edge
detections are keyed by node ID so each node's records retain their Kafka partition
ordering.

Central decisions appear on `drift.central` after the event-time window and watermark
close. Invalid edge-detection messages seen by the central processor are preserved
on `pipeline.dlq`.
See [apps/central_processor/README.md](apps/central_processor/README.md) for how the
interpretable classifier combines local votes with central statistics.

TimescaleDB is available to host tools at `localhost:5432`. The default development
database, user, and password are all documented in `.env.example`; override the password
before deploying beyond a local machine. See
[apps/storage_writer/README.md](apps/storage_writer/README.md) for the persisted tables
and useful inspection queries.

Open the live dashboard at
[http://localhost:3000/d/iot-drift-overview](http://localhost:3000/d/iot-drift-overview).
It is anonymously viewable on the local machine; administrative credentials come from
`.env`. The repository provisions the data source, experiment and node filters, three
feature plots, local alerts, central classification, ground truth, and rejected events.

The linked [baseline model evaluation dashboard](http://localhost:3000/d/iot-drift-model-evaluation)
compares injected ground truth with local detector events and central 10-second
classification windows. Its headline metrics use the selected Grafana time range
(30 minutes by default). Local detections are matched to affected node-feature targets
within a fixed 60-second tolerance; unmatched alerts are false positives and expired
unmatched targets are false negatives. Ground truth is used only for evaluation and is
never fed into either model. Database migrations are reapplied idempotently by the
one-shot `database-migrations` Compose service whenever the dependent services start.

## Validate the complete pipeline

Run the container-backed reliability suite from the requested Conda environment:

```bash
conda activate iot-drift
python scripts/validate_pipeline.py --build
```

Generated JSON reports go to ignored `results/reliability/`. The runner preserves named
volumes and leaves the core services running, but stops edge traffic when it finishes.
Classification results in these reports do not determine whether transport reliability
passes. Run `python scripts/benchmark_detector.py` for an explicit model-quality report.
See [docs/reliability-baseline.md](docs/reliability-baseline.md) for the measured baseline
and [tests/e2e/README.md](tests/e2e/README.md) for focused reruns.

## Working agreement

- Each code task starts from the latest `master` on a new `codex/` branch.
- Changes are pushed for pull-request review before they are merged into `master`.
- One concern is kept per commit so any change is easy to revert.
- Generated telemetry, checkpoints, dashboards images, and secrets are not committed.
- A phase must pass its acceptance checks before work begins on the next phase.

## Historical prototype

The original file-broker and Kafka demonstrations are under `legacy/`. They are kept
for comparison and to preserve the research history, but new code must not import from
them. Their generated presentation images remain available in earlier Git commits.
