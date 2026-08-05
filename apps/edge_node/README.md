# Edge node

This application represents exactly one IoT device. It generates temperature,
vibration, and humidity readings, maintains one River drift detector per feature, and
publishes contract-compliant records to Kafka. A JSON Lines publisher remains
available for short local inspection and unit tests.

From the repository root with the `iot-drift` Conda environment active:

```bash
python -m apps.edge_node \
  --node-id node_1 \
  --scenario local \
  --drift-start 5 \
  --duration 10 \
  --sample-rate-hz 10 \
  --output /tmp/node_1.jsonl
```

The normal default duration is `0`, meaning run until stopped. The local inspection
file contains envelopes with `topic`, `key`, and `value`, matching the Kafka publisher
boundary.

## What happens for each sample

1. The node generates one temperature, vibration, and humidity observation.
2. It publishes one `sensor.telemetry` record containing all three measurements.
3. It updates three independent local detectors—one per feature.
4. It publishes one `drift.edge.v2` batch containing all three local decisions,
   linked to the telemetry event ID.

Set `EDGE_MODEL=vae` for the proposed multivariate VAE. It preserves this batch rate
and adds reconstruction scores plus latent context under the `3.0.0` contract. Warm-up,
gated-update and checkpoint settings are listed in `.env.example`; see
`docs/proposed-neural-design.md` for the design rationale.

The default `realistic` model combines irregular node traits, semi-Markov operating
regimes, inertial sensor response, shared and node-local environmental forcing,
heteroskedastic autocorrelated noise, mean-reverting sensor wander, and occasional
decaying disturbances. There is no sinusoidal component in this model. Temperature,
vibration, and humidity have different response times and react coherently to equipment
load. Every stochastic component is seeded, so a run remains exactly reproducible
without making the nodes move in parallel.

Use `--signal-variability simple` only to compare against the earlier sinusoid-plus-
white-noise model. Transient frequency and shared-environment strength can be adjusted
with `--transient-rate-multiplier` and `--shared-environment-strength`.

Inspect a ten-minute four-node sample statistically with:

```bash
python scripts/analyze_signals.py
```

The generator is evaluated only with signal-level statistical checks. Detector results
are deliberately excluded from its acceptance criteria. To measure the current model
against ground truth without tuning the generator, run:

```bash
python scripts/benchmark_detector.py
```

The benchmark reports the observed confusion matrix, per-class precision and recall,
normal false-alarm rate, and detection delays even when performance is poor.

## Scenarios

- `none`: no injected drift
- `local`: drift applies only to `--local-drift-node`
- `global`: drift applies to every configured node
- `mixed`: drift applies to a minority cohort (`node_1` and `node_2` with four nodes)

Drift can be a `step`, `gradual`, or `exponential` increase or decrease and can target
any subset of the three features. `DRIFT_KIND` selects an additive `mean` shift, a
zero-centred `variance` multiplier, or a shared-driver `correlation` change. The latter
two expose distribution structure that independent mean-sensitive detectors may miss.
Ground truth is sent to its own logical topic and is never included in telemetry or
passed to the detector. See `docs/experimental-methodology.md` for the equations.

## Detector defaults

- ADWIN: `delta=0.05`
- Page-Hinkley: `min_instances=30`, `delta=0.005`, `threshold=50`, `alpha=0.9999`
- KSWIN: `alpha=0.005`, `window_size=100`, `stat_size=30`

These match the existing experimental models. Model tuning is intentionally deferred
until the realistic transport and central pipeline are working.

## Container behavior

The image runs as an unprivileged user on a read-only filesystem. Compose gives it a
small writable `/tmp` area containing a liveness file. The file is updated only after
a complete telemetry-and-detection sample, so container health represents continuing
work rather than merely a running Python process. In Compose, the node uses Kafka with
idempotent production, full acknowledgements, bounded delivery time, and node-ID keys.
It retries temporary local queue pressure and reconnects when the broker restarts.
