# Reliability baseline

> Historical note: this report predates the realism-first generator correction. Its
> 4/4 classification result was produced by a generator calibrated against the current
> detector and is retained only as an infrastructure checkpoint, not as evidence of
> model quality or a current acceptance target.

The realistic four-node pipeline was validated locally on 1 August 2026 with ADWIN at
5 samples per second per node. Each sample produced one telemetry event and three local
feature decisions. The tests used isolated experiment IDs and a fresh Spark checkpoint,
while preserving the normal Kafka, database, and dashboard volumes.

## Classification results

| Scenario | Expected central state | Result | First edge alert | Central delay | Telemetry rate |
| --- | --- | --- | ---: | ---: | ---: |
| No drift | `normal` | Pass | n/a | n/a | 20.08 events/s |
| Local drift | `local_drift` | Pass | 4.00 s | 9.68 s | 20.02 events/s |
| Global drift | `global_drift` | Pass | 4.00 s | 11.57 s | 20.05 events/s |
| Mixed drift | `mixed_drift` | Pass | 4.00 s | 7.98 s | 20.05 events/s |

The four expected classifications were all observed, giving 4/4 scenario accuracy for
this baseline. These are system measurements, not claims about general statistical-model
accuracy; broader parameter sweeps and repeated trials remain deferred experimentation.

## Fault results

| Fault | Expected behavior | Result | Measured outcome |
| --- | --- | --- | --- |
| Two of four nodes stopped | Central reports `insufficient_data` | Pass | 64.16 s on the local Spark runtime |
| Malformed telemetry | Route to dead-letter topic/table | Pass | 1 new dead letter |
| Event five minutes behind watermark | Retain for replay, exclude centrally | Pass | Stored; 0 central windows |
| Kafka restart under live load | Producers and consumers recover | Pass | 18.31 s to new persisted telemetry |

The TimescaleDB storage consumer ended with zero Kafka lag across all subscribed
partitions. A single resource snapshot during validation showed Spark as the dominant
local cost (roughly 1.3 GiB and up to 4.7 CPU cores); Kafka used roughly 0.9 GiB. This is
a useful capacity warning for later 8–16-node scaling, not a steady-state benchmark.

## Reproduce or extend

```bash
python scripts/validate_pipeline.py --build
python scripts/validate_pipeline.py --classification-only
python scripts/validate_pipeline.py --faults-only --fault kafka_restart
```

Reports are JSON files under ignored `results/reliability/`. The runner records scenario
counts, throughput, edge and central delays, Kafka consumer lag, resource snapshots, and
fault recovery time. It does not delete named volumes.
