# Storage writer

This service is an independent Kafka consumer that materializes the replayable event
log into TimescaleDB tables for dashboards and analysis. It commits Kafka offsets only
after the matching database transaction succeeds. Replayed events use conflict-safe
inserts, so restarting or rebuilding the consumer does not duplicate rows.

It stores telemetry, edge decisions, central decisions, experiment ground truth, and
dead letters. Raw high-rate tables have 30-day retention policies; Kafka remains the
longer-lived replay source.

## Inspect the stored stream

After starting Compose, list row counts with:

```bash
docker compose exec timescaledb psql -U iot_drift -d iot_drift -c \
  "SELECT * FROM latest_pipeline_status;"
```

The persisted tables are `telemetry`, `edge_detections`, `central_detections`,
`experiment_ground_truth`, and `dead_letters`. The `telemetry_10s` view provides a
dashboard-friendly ten-second summary while retaining per-node and per-experiment
dimensions.

Neural runs additionally populate `edge_neural_contexts`. The compact
`edge_neural_scores` view is intended for reconstruction-error dashboards and exports.
