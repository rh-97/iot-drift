# Infrastructure

The root [compose.yaml](../compose.yaml) launches a single-node Kafka 4.3.1 KRaft
broker and four isolated edge nodes from one reusable image. A fifth node is available
through the `five-nodes` profile.

## Recognizable container names

| Purpose | Container name |
| --- | --- |
| Kafka broker | `iot-kafka-broker` |
| One-shot topic initializer | `iot-kafka-topic-init` |
| Spark central processor | `iot-central-processor` |
| TimescaleDB serving store | `iot-timescaledb` |
| Kafka-to-database writer | `iot-storage-writer` |
| Edge publishers | `iot-edge-node-1` through `iot-edge-node-5` |

Kafka uses `localhost:9092` from the host and `kafka:19092` inside Compose. Its named
`iot-kafka-data` volume survives ordinary container replacement.

## Topics

| Topic | Partitions | Producer in the current phase |
| --- | ---: | --- |
| `sensor.telemetry` | one per configured edge node | Edge nodes |
| `drift.edge` | one per configured edge node | Edge nodes |
| `drift.central` | 1 | Central processor |
| `experiment.ground_truth` | 1 | Edge scenario injector |
| `pipeline.dlq` | 1 | Central validation |

## Queryable storage

TimescaleDB listens only on `127.0.0.1:5432`. Its `iot-timescaledb-data` volume survives
ordinary container replacement. The schema in `timescaledb/001_schema.sql` creates
hypertables for high-rate telemetry and local detections, regular tables for central
decisions, ground truth, and dead letters, dashboard-oriented views, and 30-day retention
policies for the high-rate tables.

The independent `iot-storage-writer` consumer commits Kafka offsets only after its
database transaction succeeds. Every table has conflict-safe event keys, making Kafka
replay safe.

The remaining infrastructure phase will add:

- Grafana data-source and dashboard provisioning

Shared service configuration uses YAML anchors to keep the file readable while each
node retains an explicit service name, node ID, and random seed.
