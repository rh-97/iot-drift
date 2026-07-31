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

Later phases will add:

- PostgreSQL/TimescaleDB schema and initialization
- Grafana data-source and dashboard provisioning
- Prometheus and exporter configuration

Shared service configuration uses YAML anchors to keep the file readable while each
node retains an explicit service name, node ID, and random seed.
