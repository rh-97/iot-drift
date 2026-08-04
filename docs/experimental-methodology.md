# Experimental methodology

## Research question and hypotheses

The study asks whether hierarchical neural context improves drift detection over the
baseline without making the streaming pipeline impractical on course-project hardware.
The primary comparison is `adwin + rules` against `vae + attention`. The hypotheses are:

1. The proposed path improves drift F1 or detection delay, especially for multivariate
   drift, while keeping false alarms acceptable.
2. It retains usable throughput and freshness at the target 40 telemetry events/s.
3. Gated continual refinement reduces normal-data false alarms without immediately
   absorbing an active drift.

The current generator supplies controlled mean-shift cases. Variance and correlation
cases will be added as a separate change before final neural claims are made.

## Experimental factors

The core matrix compares two configurations for `none`, `local`, `global`, and `mixed`
scenarios:

| Label | Edge | Central | Updates |
|---|---|---|---|
| Baseline | ADWIN | consensus rules | detector-native |
| Proposed | small VAE | latent attention | drift-gated |

The ablation matrix also evaluates VAE with rules, frozen VAE with attention, and the
gated proposed path. "Online" is deliberately described as drift-gated continual
refinement: the edge VAE updates only on confidently normal windows, while the central
prototype adapts its temporal reference rather than training attention projections.
It is not complete post-drift concept adaptation or a trained Transformer.

## Controls and reproducibility

Every baseline/proposed pair uses the same scenario and master seed. A deterministic
mapping derives four node seeds from that master seed, so signal generation is paired
while nodes remain independent. The final core matrix uses five seeds. Use seed 9001
only for smoke/development work; do not tune parameters on the five final seeds.

Each expanded configuration has a deterministic experiment ID containing a SHA-256
configuration prefix. Telemetry, decisions, truth and metrics are selected by that ID.
Every run receives a unique Spark checkpoint and attention-state path. Named Docker
volumes and database history are preserved; the runner never calls `docker compose down
-v`, truncates tables, or deletes checkpoints.

Run configurations sequentially on the same machine. Do not run paired cases at the
same time because CPU and memory contention would invalidate the systems comparison.
Record the Git revision and matrix hash with every result. Rebuild all project images
once from the revision being evaluated, then keep that revision and model parameters
fixed for the final matrix.

## Timing and labels

Final runs sample four nodes at 10 Hz. A run first establishes 60 seconds of presumed
normal behaviour, injects drift at 60 seconds, and observes at least 120 seconds of
event time. Edges continue briefly until Spark publishes a central window covering the
measurement boundary, with a 25-second timeout, and then stop explicitly.

The VAE needs 128 complete windows after its initial 16-sample buffer (about 14 seconds
at 10 Hz). Central attention calibrates on three 10-second windows. Both therefore
finish calibration before the 60-second drift point. A run with missing ground truth,
insufficient event span, or no central window covering the boundary is failed rather
than silently scored.

For edge metrics, a node-feature decision is positive only at or after ground truth
when that node and feature are listed as affected. Other decisions are negative. For
central metrics, pre-drift windows expect `normal`; post-drift windows expect the mapped
scope (`local_drift`, `mixed_drift`, or `global_drift`). A window that straddles the
ground-truth instant is excluded from classification scoring because it has ambiguous
exposure. It may still establish the earliest physically possible detection boundary.

## Measurements

The runner records:

- edge TP, FP, FN, TN, precision, recall, F1, accuracy and false-positive rate;
- central classification accuracy plus binary drift confusion metrics and first correct
  classification delay;
- telemetry count, observed nodes, event-time span, throughput, and mean/p95 database
  ingest freshness;
- storage-consumer lag and per-container mean/peak CPU and memory;
- mean persisted telemetry, edge-decision and central-decision row size as a stable
  payload-size proxy. This is not claimed to be Kafka wire size.

Accuracy alone is not a sufficient result because normal decisions dominate. Report F1,
false-positive rate and detection delay together. For each scenario/configuration,
report the mean and sample standard deviation across seeds. Also report seed-matched
proposed-minus-baseline deltas; these paired differences control for stochastic signal
difficulty. With five seeds, treat confidence intervals and significance tests as
descriptive rather than strong population evidence.

Resource results are valid only if all four nodes were observed, the event-time span
completed, storage lag stayed bounded, and containers did not restart or run out of
memory. If the M3 shows memory pressure at 8 GB Docker allocation, increasing Docker
memory is the best solution; do not alter model parameters midway through the matrix.

## Execution

On the M1, run tests and inspect expansion without starting the pipeline:

```bash
python3 scripts/run_experiments.py --matrix config/experiments/smoke.json --dry-run
```

On the M3 Pro, allocate 8 GB to Docker Desktop, clone or pull the exact revision, and
run from the repository root:

```bash
python3 -m unittest discover -s tests -v
python3 scripts/run_experiments.py --matrix config/experiments/smoke.json --build
python3 scripts/run_experiments.py --matrix config/experiments/core.json --resume
python3 scripts/run_experiments.py --matrix config/experiments/ablations.json --resume
python3 scripts/summarize_experiments.py
```

Use `--only global`, `--max-runs 1`, and `--keep-running` for diagnosis. `--resume`
skips only a completed result whose configuration hash still matches. By default the
runner stops Compose services after the matrix but preserves all volumes and rows.
It refuses to append a new attempt to an experiment ID that already has stored events;
change the case name or seed after diagnosing a failed partial run.
Results are written under ignored `results/experiments/<matrix>/`; copy the CSV exports
needed for the report to the approved report-data location only after the final run.

Reliability/fault experiments remain separate in `scripts/validate_pipeline.py`. They
test transport recovery and malformed/late data handling, not comparative model quality.
