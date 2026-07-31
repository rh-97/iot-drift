# End-to-end reliability validation

Run the complete container-backed validation from the repository root:

```bash
conda activate iot-drift
python scripts/validate_pipeline.py --build
```

The runner verifies normal, local, global, and mixed central classifications; half-node
dropout; malformed-event dead-letter handling; late-event watermark behavior; and Kafka
restart recovery. It also records event throughput, edge and central detection delay,
storage-consumer lag, and a per-container CPU/memory snapshot.

Reports are written under ignored `results/reliability/`. The runner stops edge traffic
when finished but deliberately leaves Kafka, the central processor, TimescaleDB, the
storage writer, and Grafana running. It never deletes named volumes.

For a focused rerun, use `--classification-only`, `--faults-only`, or—for example—
`--faults-only --fault dropout`. Edit
`config/reliability_scenarios.json` to change rates or timeouts without changing Python
code.
