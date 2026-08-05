# Experimental methodology

## Research question

The study asks whether a hierarchical neural model improves drift detection over the
baseline while remaining practical on course-project hardware. The baseline is an
independent ADWIN detector per feature followed by central consensus rules. The proposed
path is a small multivariate edge VAE followed by central temporal node attention.

The main hypotheses are that the proposed path can improve F1 or detection delay for
multivariate variance/correlation changes, retain acceptable false-alarm behaviour, and
maintain usable throughput and freshness at 40 telemetry events/s. Results must be
reported even when they do not support a hypothesis.

## Compared models

| Label | Edge model | Central model | Continual behaviour |
|---|---|---|---|
| Baseline | ADWIN per feature | consensus rules | detector-native updates |
| Proposed | windowed multivariate VAE | temporal node attention | drift-gated refinement |

The term *online* is used carefully. The VAE updates only on confidently normal windows.
The central prototype calibrates and adapts its temporal reference; it does not train
query/key/value projections. This is drift-gated continual refinement, not complete
post-drift concept adaptation and not a trained Transformer.

## Controlled drift construction

Let `f(t)` be the existing step, gradual, or exponential drift fraction, equal to zero
before injection and approaching one afterward.

### Mean drift

For affected feature `i`, an additive shift is applied:

```text
x'_i(t) = x_i(t) + direction × magnitude_i × f(t)
```

This is the sanity-check case because both ADWIN and the VAE should be able to respond
to a sufficiently large location change.

### Variance drift

The physical operating level is left unchanged while the stochastic residual (sensor
noise, wander, and transient disturbance) is scaled:

```text
r'_i(t) = r_i(t) × [1 + f(t) × (k - 1)]
```

The final multiplier `k` is 2.0 for an increase and `1/k` for a decrease. Because the
residual is approximately zero-centred, this changes spread without deliberately
changing the expected physical level. Unit tests check both increased spread and small
mean difference against an identically seeded clean signal.

### Correlation drift

For affected features, independent coloured noise is mixed with one deterministic
node-local shared driver `z(t)`:

```text
e'_i(t) = sqrt(1 - rho_i(t)^2) × e_i(t) + rho_i(t) × sigma_i × z(t)
rho_i(t) = loading_i × 0.85 × f(t)
```

Temperature and vibration use the same loading; humidity uses the opposite loading.
The square-root term approximately preserves marginal noise variance while changing
cross-feature dependence. The driver is seeded and autocorrelated, so the change is
repeatable and is not a one-sample impulse. Tests verify increased cross-feature
dependence without a material mean shift.

## Experimental factors and final matrix

The final core matrix contains these conditions for both models:

1. No injected drift.
2. Mean, local, step.
3. Mean, mixed, step.
4. Mean, global, step.
5. Mean, global, gradual.
6. Variance, local, step.
7. Variance, global, step.
8. Correlation, local, step.
9. Correlation, global, gradual.

Five final master seeds (`11003`, `22003`, `33003`, `44003`, `55003`) give 90 core
runs. Seed `9001` is reserved for eight short smoke runs and must not be used to tune
from final results. Fifteen ablation runs compare VAE/rules, frozen VAE/attention, and
gated VAE/attention. Total planned execution is 113 runs.

## Pairing, isolation, and reproducibility

Every baseline/proposed pair has the same condition and master seed. Four deterministic
node seeds drive node-local behaviour, while a separate shared seed drives common
environmental forcing. The shared forcing no longer depends on experiment ID, so paired
models receive the same generated signal realization despite having different result IDs.

Each expanded configuration has a deterministic experiment ID containing a configuration
hash. Each run receives its own Spark checkpoint and attention-state path. Runs execute
sequentially to avoid resource contention. The runner refuses to append a new attempt to
an ID with existing rows, never truncates the database, and never deletes named volumes.
On `--resume`, an interrupted/failed case receives a fresh `-rN` ID and checkpoints;
the failed attempt remains available for diagnosis and is excluded from summaries.
Every result records the Git revision, matrix path, configuration hash, effective Docker
environment, and exact node seeds.

## Timing and labels

Final runs use four nodes at 10 Hz. Drift begins after 60 seconds of presumed-normal
behaviour, and at least 120 seconds of event time is measured. Edges remain active only
until Spark publishes a window covering the measurement boundary, with a 25-second
timeout, then stop explicitly.

The VAE fills a 16-sample window and calibrates on 128 complete windows (about 14 seconds
at 10 Hz). Attention calibrates on three 10-second windows. Both finish before injection.
A run fails if ground truth is missing, four nodes are not represented, the event span is
short, or no central window covers the measurement boundary.

For edge scoring, a node-feature decision is positive only after truth when that node and
feature are listed as affected. All other decisions are negative. For central scoring,
pre-drift windows expect `normal`; post-drift windows expect the truth scope mapped to
`local_drift`, `mixed_drift`, or `global_drift`. A central window straddling injection is
excluded from classification accuracy because its exposure is ambiguous.

## Measurements

Each portable result JSON contains:

- edge TP, FP, FN, TN, precision, recall, F1, accuracy and false-positive rate;
- central classification accuracy, binary drift metrics and correct detection delay;
- throughput, mean/p95 telemetry freshness, and mean/p95 central freshness;
- Kafka storage-consumer lag;
- system and per-container mean/peak CPU and memory;
- persisted row-size estimates as a reproducible payload proxy (not Kafka wire size);
- one-second sensor, VAE, edge-alert, central-score, classification and ground-truth
  timelines for offline figures.

Accuracy is not reported alone because normal decisions dominate. F1, false-positive
rate, and delay must be interpreted together. For each condition/model, report mean and
sample standard deviation across five seeds. Also report seed-paired proposed-minus-
baseline differences. With five seeds, any confidence interval or significance test is
descriptive rather than strong population evidence.

## Report outputs

`scripts/generate_experiment_report.py` creates CSV and Markdown tables plus PNG/PDF
figures for model performance, system performance, confusion matrices, paired deltas,
and fixed-seed (`33003`) mean/variance/correlation timelines. The fixed seed prevents
post-hoc selection of the most attractive trace. Generated text explicitly avoids a
claim of superiority unless measured paired results support it.

Resource results are valid only if all nodes were observed, lag remained bounded, and
containers did not restart or run out of memory. Start the M3 with 8 GiB Docker memory.
If measured pressure causes OOM or restarts, increasing Docker memory is the best
solution; do not change model dimensions during the final matrix.

Reliability/fault experiments in `scripts/validate_pipeline.py` remain separate. They
test transport recovery and invalid/late data handling, not comparative model quality.
Exact execution and recovery instructions are in [m3-experiment-runbook.md](m3-experiment-runbook.md).
