# Central processor

This service consumes `drift.edge.v2` for classification. Each edge batch already
contains its observed values and local baselines, so Spark groups decisions directly
into event-time windows without a stream-to-stream join or a duplicate telemetry
subscription.

The container pins Spark 4.0.2. Spark 4.1.x is intentionally avoided because Apache's
open SPARK-55271 regression can terminate Kafka micro-batches during progress
reporting.

For every completed window, the pure-Python consensus classifier combines:

- the local detector votes for every node and feature;
- observed-node coverage;
- baseline-relative mean shift;
- average cross-sectional dispersion between nodes; and
- average pairwise node correlation.

A local detector pulse becomes an affected-node vote only when the same node and
feature also exceed a configurable baseline-shift threshold. This keeps the unchanged
local models useful while preventing ordinary seasonal movement from turning isolated
change pulses into network-wide false alerts.

It publishes one deterministic `drift.central` event classified as `normal`,
`local_drift`, `global_drift`, `mixed_drift`, or `insufficient_data`. Invalid Kafka
records are preserved on `pipeline.dlq` with their original topic, partition, offset,
payload, and validation failure context.

The Spark infrastructure is isolated in `stream.py`; `classifier.py` has no Spark or
Kafka dependency. This is the seam for later central-model experiments.

`CENTRAL_MODEL=attention` selects the proposed temporal node-attention classifier and
requires neural `3.0.0` edge batches. The default `rules` mode remains the interpretable
baseline, and each mode uses a separate Spark checkpoint directory.

Container readiness means both Spark streaming queries started successfully. An idle
Kafka topic is valid, so the health check does not treat a quiet sensor network as a
failed central processor; an exited Spark process still stops the container.
