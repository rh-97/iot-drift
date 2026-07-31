# Architecture

## Objective

Build a realistic but locally operable IoT pipeline where edge nodes make immediate
feature-level drift decisions and a central service decides whether observed changes
are local, global, mixed, or normal.

## Runtime services

```mermaid
flowchart LR
    subgraph Edge[Independent edge containers]
        E1[edge-1]
        E2[edge-2]
        E3[edge-3]
        E4[edge-4]
        E5[edge-5 optional]
    end

    subgraph Kafka[Kafka event backbone]
        T[sensor.telemetry]
        L[drift.edge]
        C[drift.central]
        D[pipeline.dlq]
    end

    subgraph Central[Central processing]
        S[Spark Structured Streaming]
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

### Kafka

Kafka decouples edge generation from central processing and allows replay. Telemetry
is keyed by `node_id`, preserving order for each node. Detection events use separate
topics so raw data and decisions can be retained and scaled independently.

### Central processor

The central processor uses event-time windows. It combines baseline-relative feature
shifts with feature-level edge decisions, node consensus, change direction, dispersion,
and correlation. Its first classifier is intentionally interpretable:

- `normal`: no sustained meaningful shift
- `local_drift`: a minority of nodes is affected
- `global_drift`: a configured majority changes consistently
- `mixed_drift`: multiple inconsistent changes occur
- `insufficient_data`: too many expected nodes are missing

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
