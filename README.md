# Realistic IoT Drift Pipeline

This project is being rebuilt as an understandable, containerized edge-to-central
streaming system. Four independent IoT edge nodes will generate multivariate
telemetry, detect drift locally, publish through Kafka, and feed a central processor
that distinguishes local, global, and mixed drift. PostgreSQL/TimescaleDB will serve
the results to a provisioned Grafana dashboard.

## Current status

Phases 0 and 1 are complete: the repository foundation and versioned event contracts
are in place. The realistic pipeline is intentionally not runnable yet; Phase 2 will
build the first active edge-node application. Each phase is completed, tested,
committed, and approved before the next begins.

## The three sensor features

Every node will publish three actual measurements rather than treating metadata as
features:

- `temperature_c` — slow thermal cycles, trend, noise, and injected drift
- `vibration_rms` — faster periodic motion, equipment noise, and injected drift
- `humidity_pct` — bounded environmental cycles, noise, and injected drift

The existing ADWIN, Page-Hinkley, and KSWIN algorithms will remain available. The
first working pipeline will use ADWIN by default and run one detector per feature.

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

## Working agreement

- Development happens on `codex/realistic-streaming-pipeline`.
- One concern is kept per commit so any change is easy to revert.
- Generated telemetry, checkpoints, dashboards images, and secrets are not committed.
- A phase must pass its acceptance checks before work begins on the next phase.

## Historical prototype

The original file-broker and Kafka demonstrations are under `legacy/`. They are kept
for comparison and to preserve the research history, but new code must not import from
them. Their generated presentation images remain available in earlier Git commits.
