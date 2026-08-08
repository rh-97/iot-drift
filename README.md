# Realistic IoT Drift Pipeline

This repository implements a containerized, edge-to-central streaming pipeline for
detecting local, mixed, and global concept drift in distributed IoT telemetry. Four
independent edge nodes generate temperature, vibration, and humidity measurements,
classify drift locally, and publish events through Kafka. A Spark Structured Streaming
processor combines the edge evidence into 10-second network decisions. A separate
storage consumer persists every event type to TimescaleDB, and Grafana provides the
live operational view.

Two model paths run on the same transport, storage, and experiment infrastructure:

| Path | Edge detector | Central detector |
|---|---|---|
| Baseline (default) | Independent ADWIN detector per feature | Edge consensus with central statistics |
| Proposed | Online multivariate variational autoencoder (VAE) | Temporal node attention |

The implementation is complete through the reproducible experiment and reporting
tooling. Model quality is reported separately from pipeline reliability; ground truth
is stored for evaluation and is never provided to either detector.

## Pipeline at a glance

```text
four edge nodes
  ├─ sensor.telemetry ──────────────────────────┐
  └─ drift.edge.v2 (schema v2 or v3 evidence) ─┼─> Kafka
                                                │
drift.edge.v2 ─> Spark Structured Streaming ─> drift.central
                                                │
Kafka topics ─> storage writer ─> TimescaleDB ─> Grafana
```

Spark consumes edge-detection batches, not raw telemetry. The storage writer consumes
telemetry, edge detections, central decisions, experiment ground truth, and dead-letter
records and materializes them in TimescaleDB.

## Repository map

```text
.
├── apps/
│   ├── edge_node/             Sensor simulation and ADWIN/VAE edge detection
│   ├── central_processor/     Spark streaming and rules/attention classification
│   └── storage_writer/        Kafka-to-TimescaleDB persistence
├── config/experiments/        Frozen smoke, core, and ablation matrices
├── contracts/                 Versioned Kafka event schemas and examples
├── docs/                      Architecture, methodology, runbooks, and known issues
├── infrastructure/            Database migrations and Grafana provisioning
├── scripts/                   Validation, experiment, and reporting entry points
├── tests/                     Unit, integration, and end-to-end tests
├── compose.yaml               Complete local deployment topology
└── legacy/                    Preserved prototypes; not part of the active runtime
```

For design detail, start with [docs/architecture.md](docs/architecture.md) and
[docs/proposed-neural-design.md](docs/proposed-neural-design.md).

## Prerequisites

- Docker Desktop with Docker Compose v2
- Python 3.11 for host-side tests, experiment orchestration, and report generation
- The Conda environment described by `environment.yml`

Create or update the Python environment:

```bash
conda env update --file environment.yml
conda activate iot-drift
python --version
```

The reported Python version must be 3.11. If Conda activation is unreliable, use the
absolute Python executable shown by `conda env list` for every command.

Create optional local overrides without committing them:

```bash
cp -n .env.example .env
```

The defaults are suitable for local development. Change the database and Grafana
passwords before deploying beyond a local machine.

## Run the pipeline

### 1. Validate and start the default baseline

Start Kafka, TimescaleDB, the storage writer, Grafana, Spark, and four ADWIN edge nodes:

```bash
docker compose config --quiet
docker compose up --detach --build
docker compose ps
```

With the default `SCENARIO=none`, the services generate and process a continuous normal
stream. Container names include `iot-kafka-broker`, `iot-central-processor`,
`iot-timescaledb`, `iot-storage-writer`, `iot-grafana-dashboard`, and
`iot-edge-node-1` through `iot-edge-node-4`.

### 2. Run a baseline drift demonstration

Use a unique experiment ID whenever a new demonstration should remain distinguishable
in Kafka, TimescaleDB, and Grafana:

```bash
EXPERIMENT_ID=demo-baseline-global-001 \
EDGE_MODEL=adwin CENTRAL_MODEL=rules \
SCENARIO=global DRIFT_START_SECONDS=15 \
docker compose up --detach --build --force-recreate
```

The edge nodes run until stopped. Change `SCENARIO` to `local` or `mixed`, or set
`DRIFT_KIND` to `variance` or `correlation`, for a different demonstration. These
overrides are for interactive use; they do not modify the frozen experiment matrices.

### 3. Run the proposed model path

Start all model-dependent services together so the central container receives the same
configuration as the edge containers:

```bash
EXPERIMENT_ID=demo-proposed-global-001 \
EDGE_MODEL=vae CENTRAL_MODEL=attention \
SCENARIO=global DRIFT_START_SECONDS=60 \
docker compose up --detach --build --force-recreate
```

The VAE uses a 16-sample, three-feature window, 128 warm-up updates, a 99th-percentile
calibration threshold, and three-event persistence. The attention classifier uses
three warm-up central windows, a 99th-percentile threshold with its configured safety
multiplier, and two-window persistence. See
[docs/proposed-neural-design.md](docs/proposed-neural-design.md) for the equations and
online-update behavior.

### 4. Inspect the running system

```bash
docker compose ps
docker compose logs --follow edge-1 central-processor storage-writer
docker stats --no-stream
```

Open the dashboards:

- [Pipeline overview](http://localhost:3000/d/iot-drift-overview)
- [Model evaluation](http://localhost:3000/d/iot-drift-model-evaluation)

Kafka is exposed to host tools at `localhost:9092`; containers use `kafka:19092`.
TimescaleDB is exposed at `localhost:5432`. Central decisions appear only after the
event-time window and watermark close, so an initial delay is expected.

The active topics are:

- `sensor.telemetry` — raw measurements from the edge nodes
- `drift.edge.v2` — baseline schema-v2 or proposed schema-v3 edge evidence
- `drift.central` — network-level classifications from Spark
- `experiment.ground_truth` — evaluation-only drift declarations
- `pipeline.dlq` — invalid edge messages retained for inspection

### 5. Stop safely

```bash
docker compose down
```

A normal `docker compose down` removes containers and the Compose network but preserves
Kafka logs, TimescaleDB rows, Grafana state, model checkpoints, and Spark checkpoints in
named volumes. **Do not use `docker compose down -v` unless permanent data deletion is
explicitly intended.**

To enable the optional fifth edge node, keep the topology size consistent:

```bash
EXPECTED_NODES=5 docker compose --profile five-nodes up --detach
```

## Run tests and reliability validation

Run the complete host-side test suite:

```bash
conda activate iot-drift
python -m unittest discover -s tests -p 'test_*.py' -v
```

Run the container-backed reliability scenarios:

```bash
python scripts/validate_pipeline.py --build
```

Reliability reports are written to ignored `results/reliability/`. The runner preserves
named volumes and leaves core services available, but stops edge traffic when it
finishes. See [docs/reliability-baseline.md](docs/reliability-baseline.md) and
[tests/e2e/README.md](tests/e2e/README.md).

## Experiment design

The experiment runner expands versioned JSON matrices into deterministic cases. Every
case receives a configuration hash, fixed node seeds, a unique experiment ID, an
isolated Spark checkpoint, an isolated attention-state file, a manifest entry, and a
portable JSON result. Existing database rows and Docker volumes are never deleted.

| Matrix | Purpose | Design | Scored? |
|---|---|---|---|
| `smoke.json` | Fast integration check | 8 cases, seed 9001, 2 Hz, 30 seconds | No |
| `core.json` | Baseline-versus-proposed evaluation | 18 cases × 5 paired seeds = 90 runs | Yes |
| `ablations.json` | VAE/rules and frozen/gated attention checks | 5 cases × 3 seeds = 15 runs | Yes |

The frozen core study uses four nodes at 10 Hz per node, three sensor features, a
120-second measurement, drift onset at 60 seconds, 10-second central windows and
watermarks, and a 25-second drain timeout. It covers no-drift controls plus mean,
variance, and correlation drift across selected local, mixed, and global scopes and
step or gradual shapes. Baseline and proposed cases use the same five seeds:
`11003`, `22003`, `33003`, `44003`, and `55003`.

Do not tune the committed matrices or seeds while producing results intended to belong
to this study. A custom diagnostic should use a distinct matrix name and an ignored
output directory so it cannot collide with official runs.

## Run targeted or custom experiments

Preview a matrix without starting Docker:

```bash
python scripts/run_experiments.py \
  --matrix config/experiments/smoke.json \
  --dry-run
```

Run one named smoke case and leave the infrastructure available for inspection:

```bash
python scripts/run_experiments.py \
  --matrix config/experiments/smoke.json \
  --only proposed-mean-global \
  --max-runs 1 \
  --build \
  --keep-running
```

Results are written by default to:

```text
results/experiments/<matrix>/manifest.json
results/experiments/<matrix>/runs/<experiment-id>.json
```

Resume a partially completed matrix without overwriting completed or failed attempts:

```bash
python scripts/run_experiments.py \
  --matrix config/experiments/smoke.json \
  --resume
```

`--resume` skips configurations that already have a completed result. A preserved
failed or interrupted attempt is retried with a new `-rN` experiment ID and checkpoint.
Use `--output-dir results/<unique-name>` for diagnostics that must remain separate from
the default study output.

## Run the complete staged study

The official orchestration wrapper requires Python 3.11, a clean Git worktree, at least
8 GiB of Docker memory, and at least 20 GiB of free disk. Run the stages in order:

```bash
python scripts/run_m3_study.py verify
python scripts/run_m3_study.py smoke
python scripts/run_m3_study.py final
```

- `verify` runs the full test suite, validates Compose, checks machine capacity, and
  expands all matrices without launching experiments.
- `smoke` builds the images and requires all 8 non-scored smoke runs to complete.
- `final` resumes the 90 core runs and 15 ablations, generates the report, and creates
  `results/iot-drift-final-results.tar.gz`.

The final stage can take approximately 6–9 hours. Use a persistent terminal session and
monitor it from a second terminal with `docker compose ps` and `docker stats`. Do not run
multiple experiment runners against the same output directory.

Regenerate tables and figures from completed portable JSON without rerunning Docker:

```bash
python scripts/run_m3_study.py report
```

Expected final artifacts include:

```text
results/experiments/core/runs/                 90 JSON results
results/experiments/ablations/runs/            15 JSON results
results/experiments/report/tables/              CSV and Markdown tables
results/experiments/report/figures/             PNG and PDF figures
results/experiments/report/report_summary.md
results/experiments/report/report_manifest.json
results/iot-drift-final-results.tar.gz
```

The authoritative operational procedure is
[docs/m3-experiment-runbook.md](docs/m3-experiment-runbook.md). Metric definitions,
pairing rules, and interpretation constraints are documented in
[docs/experimental-methodology.md](docs/experimental-methodology.md) and
[docs/results-and-reporting.md](docs/results-and-reporting.md).

## Data and result safety

- Use a unique `EXPERIMENT_ID` for each manual run.
- Never delete named Docker volumes as part of normal operation or experiment recovery.
- Never overwrite or delete an existing experiment result to make a retry appear clean.
- Keep generated telemetry, checkpoints, screenshots, reports, archives, and secrets
  local unless a separate reviewed commit intentionally selects them.
- Numerical performance is an experimental result, not a pipeline pass condition.

## Historical prototype

The original file-broker and Kafka demonstrations remain under `legacy/` for historical
comparison. Active code and documentation must not import from or instruct users to run
that prototype.
