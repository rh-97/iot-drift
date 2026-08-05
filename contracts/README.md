# Event contracts

These JSON Schemas are the shared boundary between edge nodes, Kafka, the central
processor, storage, and tests. Contracts are deliberately small and strict:
unknown fields are rejected so accidental producer/consumer differences fail visibly.

| Contract | Kafka topic | Purpose |
|---|---|---|
| `telemetry.schema.json` | `sensor.telemetry` | Three-feature observations from edge nodes |
| `edge-detection.schema.json` | `drift.edge.v2` | Three local feature decisions for one sample |
| `edge-neural-detection.schema.json` | `drift.edge.v2` | VAE decisions plus latent context |
| `central-detection.schema.json` | `drift.central` | Windowed network classification |
| `dead-letter.schema.json` | `pipeline.dlq` | Rejected payload and diagnostic context |
| `ground-truth.schema.json` | `experiment.ground_truth` | Evaluation-only injected-drift record |

## Feature names and units

- `temperature_c`: degrees Celsius, valid contract range -50 to 150
- `vibration_rms`: root-mean-square vibration amplitude, valid range 0 to 100
- `humidity_pct`: relative humidity percentage, valid range 0 to 100

Ranges protect the pipeline against obviously corrupt messages. Later node
configuration will use narrower realistic operating ranges.

## Important separation

Telemetry contains `experiment_id` for traceability but does not expose scenario,
injected magnitude, affected nodes, or drift labels. Those values exist only in the
ground-truth event and evaluation store. Edge and central models must not subscribe to
`experiment.ground_truth`.

## Kafka keys

- Telemetry and edge-detection batches are keyed by `node_id` to preserve per-node ordering.
- Central detections and ground truth are keyed by `experiment_id`.
- Dead letters retain their original topic, partition, offset, and payload when known.

## Compatibility policy

- Additive optional fields require a minor schema version.
- Removing, renaming, changing the meaning of, or making a field required requires a
  major schema version and a new topic migration plan.
- Producers include `schema_version`; consumers reject unsupported versions to the
  dead-letter topic.

Baseline batches use version `2.0.0`. Neural batches use version `3.0.0` because they
add required model context and change detector semantics. Both keep three feature
decisions and one Kafka message per node sample.

`experiment-result.schema.json` separately versions local experiment-runner output. It
is a result-artifact contract and is not published to Kafka.

Ground truth version `1.1.0` adds `drift_kind` so mean, variance, and correlation
interventions remain distinguishable in evaluation and report exports.
