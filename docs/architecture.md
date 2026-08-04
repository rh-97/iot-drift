# Architecture

## Objective

Build a realistic but locally operable IoT pipeline where edge nodes make immediate
feature-level drift decisions and a central service decides whether observed changes
are local, global, mixed, or normal.

## Runtime services

```mermaid
flowchart LR
    subgraph Edge[Independent edge containers]
        E1[iot-edge-node-1]
        E2[iot-edge-node-2]
        E3[iot-edge-node-3]
        E4[iot-edge-node-4]
        E5[iot-edge-node-5 optional]
    end

    subgraph Kafka[Kafka event backbone]
        T[sensor.telemetry]
        L[drift.edge.v2]
        C[drift.central]
        D[pipeline.dlq]
    end

    subgraph Central[Central processing]
        S[iot-central-processor / Spark Structured Streaming]
        M[Network drift classifier]
    end

    subgraph Serving[Storage and interface]
        P[PostgreSQL / TimescaleDB]
        G[Grafana]
    end

    E1 & E2 & E3 & E4 & E5 --> T
    E1 & E2 & E3 & E4 & E5 --> L
    T & L --> S --> M --> C
    S & M --> P --> G
    D -. invalid events .-> P
```

Compose isolates services on one machine. This represents independent nodes for
development, failure testing, and later migration to separate VMs; it is not presented
as a physically distributed deployment.

## Data responsibilities

### Edge node

Each edge node owns its signal state and local detector state. It publishes all three
measurements at a configurable sampling rate and immediately publishes local detector
events. Ground-truth drift fields are recorded for evaluation but never supplied to a
detector.

The optional proposed mode replaces the three independent detectors with one small
multivariate VAE. Reconstruction errors provide feature decisions and the latent mean
supplies compact central context. Baseline and proposed modes use separately versioned
strict contracts.

### Kafka

Kafka decouples edge generation from central processing and allows replay. Telemetry
is keyed by `node_id`, preserving order for each node. Detection events use separate
topics so raw data and decisions can be retained and scaled independently.

### Central processor

The central processor uses event-time windows. It combines baseline-relative feature
shifts with feature-level edge decisions, node consensus, dispersion, and correlation.
Its first classifier is intentionally interpretable:

- `normal`: no sustained meaningful shift
- `local_drift`: a minority of nodes is affected
- `global_drift`: a configured majority changes consistently
- `mixed_drift`: multiple inconsistent changes occur
- `insufficient_data`: too many expected nodes are missing

The optional proposed classifier applies temporal scaled dot-product attention to edge
latent contexts. It compares the attended network state with a calibrated reference and
emits the same classification vocabulary for compatible persistence and evaluation.

A local detector pulse is counted as an affected-node vote only when its feature also
has a meaningful baseline-relative shift. This preserves the unchanged edge models
while filtering isolated seasonal change pulses at the network layer.

### Storage and Grafana

Kafka remains the transport and replay log. PostgreSQL/TimescaleDB is the query-serving
store. Grafana reads the database for sensor and drift views and later reads Prometheus
for Kafka, Spark, and container health.

## Design boundaries

- Models do not contain broker or database code.
- Signal generation does not publish directly; it returns typed events.
- Kafka settings come from configuration, never hardcoded hostnames.
- Grafana does not consume Kafka directly.
- Experiment ground truth is separated from detector inputs.
- The realistic pipeline does not depend on files under `legacy/`.
