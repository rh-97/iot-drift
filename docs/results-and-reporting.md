# Results and reporting guide

The report generator turns completed portable run JSON into course-report artifacts.
Run `python scripts/run_m3_study.py report` after all matrices complete.

## Tables

- `runs.csv`: one row per completed run, useful for independent checking.
- `performance_and_system_summary.csv`: mean and sample standard deviation by frozen
  case and model.
- `paired_deltas.csv`: proposed minus baseline for the same seed and condition.
- `confusion_matrices.csv`: edge and central TP/FP/FN/TN counts.
- `performance_and_system_summary.md`: a directly readable report table.

## Figures

- `model_performance`: central F1, edge false-positive rate, and detection delay.
- `system_performance`: throughput, freshness, CPU, and memory.
- `confusion_matrices`: aggregated baseline/proposed edge and central matrices.
- `paired_deltas`: seed-level changes, with zero marking no difference.
- `timeline_mean`, `timeline_variance`, `timeline_correlation`: fixed-seed examples
  showing normalized sensor signals, reconstruction error, edge alerts, attention score,
  central classification, and the ground-truth injection time.

Every figure is exported as both PNG and PDF. PNG is convenient for slides and Word;
PDF preserves vectors for a typeset report.

## Interpretation rules

- Higher F1 and accuracy are favourable.
- Lower false-positive rate and detection delay are favourable.
- A negative delay delta is an improvement because paired delta is proposed minus baseline.
- Throughput should remain near the 40-event/s input rate.
- Freshness, lag, CPU, and memory establish operational cost; they do not determine model
  accuracy.
- Persisted row size is labelled as a payload proxy and must not be described as exact
  Kafka wire size.
- Do not select a different timeline seed because it looks clearer. Seed 33003 is fixed
  before results are observed.
- Report failures and null metrics rather than substituting zeros.
