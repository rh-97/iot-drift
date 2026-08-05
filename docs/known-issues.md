# Known issues

## Smoke matrix crashed on `attention_warmup_windows` below the validation floor (fixed)

**Status:** Fixed in `config/experiments/smoke.json`. Documented here for review since the
runbook (`docs/m3-experiment-runbook.md`) requires code corrections to be committed and
reviewed before rerunning a stage.

**Symptom:** Running `python scripts/run_m3_study.py smoke` failed all 8 of 8 runs. Every
`central-processor` container crash-looped on startup with:

```text
ValueError: attention warm-up must be at least 3 and persistence positive
```

This happened for every case, including `baseline-*` cases that use `central_model=rules`
and never exercise the attention model.

**Root cause:** `apps/central_processor/config.py` (`CentralConfig.validate()`) enforces
`attention_warmup_windows >= 3` unconditionally, regardless of `central_model`:

```python
if self.attention_warmup_windows < 3 or self.attention_persistence < 1:
    raise ValueError("attention warm-up must be at least 3 and persistence positive")
```

`config/experiments/smoke.json` set `attention_warmup_windows: 2` in its case defaults,
which every smoke case inherits (there's only one `defaults` block for the whole matrix).
`config/experiments/core.json` and `config/experiments/ablations.json` both correctly use
`3`; only `smoke.json` used `2`.

**Timeline (verified against git history, not assumption):**

- `157faf8` ("feat(neural): add hierarchical VAE attention prototype") introduced the
  `attention_warmup_windows` field and the `>= 3` validation rule in `config.py`.
- `a552f38` ("feat(experiments): add reproducible neural evaluation runner"), which is
  **later** than `157faf8`, introduced `config/experiments/smoke.json` with
  `attention_warmup_windows: 2` — already inconsistent with the validation rule that
  existed at the time the file was written.
- The value has not changed since. It is present, unchanged, on current `master`
  (`origin/master` at `1409e74`) and on `codex/final-experiment-tooling`
  (`git diff master...codex/final-experiment-tooling -- apps/central_processor/config.py`
  is empty; the two branches' `config.py` are byte-identical). The feature branch only
  expanded `smoke.json` from 4 to 8 cases and did not touch the offending line.

Practical implication: as far as could be determined from the repository history, the
smoke stage had never been run to completion before this M3 study attempt — the
crashing config and the validation that rejects it have coexisted since the config file
was created.

**Fix applied:** Changed `config/experiments/smoke.json`'s `attention_warmup_windows`
from `2` to `3`, matching `core.json` and `ablations.json`. This only affects the
disposable smoke check (its own description says "not used for reported model scores");
it does not touch `core.json`, `ablations.json`, or any detector/model source code, so it
has no effect on the frozen core/ablations study or on reported results.

**Alternative considered and rejected:** Making the `config.py` validation conditional on
`central_model == "attention"` would still leave the four `proposed-*` smoke cases
failing (they set `central_model=attention` with the same `attention_warmup_windows: 2`),
so it would need to be paired with also lowering the floor itself — which starts to look
like changing a real minimum-data requirement of the attention detector's calibration
logic, not just wiring. Rejected in favor of the smaller, matrix-only fix above.

**Suggested follow-up for a maintainer:** Consider adding a schema-level check (or a unit
test alongside `tests/unit/test_experiment_runner.py`) that fails fast if any experiment
matrix's `attention_warmup_windows`/`attention_persistence` defaults violate
`CentralConfig`'s validation floor, so this class of bug is caught before a multi-hour
study run rather than by running it.

## Smoke matrix's timing budget was too tight for real pipeline latency (fixed)

**Status:** Fixed in `config/experiments/smoke.json` and `scripts/run_experiments.py`.
Documented here for review per the same runbook requirement as above.

**Symptom:** After the `attention_warmup_windows` fix above, `central-processor` started
healthy on every case (no more crash loop), but all 8 of 8 smoke cases still failed:

- All 4 `baseline-*` (`central_model=rules`) cases and `proposed-none`
  (`central_model=attention`, `scenario=none`) failed with:
  `timed out after 15s waiting for central window covering measurement boundary; last=False`
- The 3 remaining `proposed-*` cases (`scenario` set to `global`) failed with:
  `ground truth was not persisted`

**Investigation (to rule out a backlog/environment artifact before treating this as a
matrix bug):**

- Checked Kafka consumer lag for `iot-storage-writer-v1` (the only registered consumer
  group) across all topics: `LAG=0` on every partition. No backlog from the earlier
  crash-looping attempt was being replayed.
- Checked `apps/central_processor/stream.py`: the Kafka source uses
  `startingOffsets: "latest"` with a checkpoint path unique per `experiment_id`
  (`checkpoint = f".../checkpoints/experiments/{case.experiment_id}/spark"`), so each run
  starts fresh and cannot be consuming another experiment's backlog.
- Compared timing budgets across matrices:

  | | `measurement_seconds` | `drain_seconds` | `central_window`/`watermark` |
  |---|---:|---:|---:|
  | `smoke.json` (before fix) | 30 | 15 | 5s / 5s |
  | `core.json` / `ablations.json` | 120 | 25 | 10s / 10s |

  Smoke's `drain_seconds` exceeds its own `window+watermark` (10s) by the same nominal
  5s buffer as core/ablations (25s vs 20s). But `central-processor` is fully
  `--force-recreate`d (fresh JVM/Spark session) for every single case in every matrix, and
  that fixed per-case startup cost does not shrink along with a smaller window size — so
  smoke's tighter absolute budget has far less room to absorb it. Observed wall-clock time
  per smoke case was ~60-75s even though the configured measurement+drain only account for
  45s, consistent with a largely fixed (not window-proportional) startup cost.

**Root causes (two distinct ones, addressed separately):**

1. `drain_seconds: 15` in `config/experiments/smoke.json` was not enough margin for a
   freshly-started Spark structured-streaming job to close its first window on this
   hardware, even though the same nominal ratio "worked" on paper against core/ablations.
2. Independently, the ground-truth check in `scripts/run_experiments.py` (`run_case`) was
   a one-shot assertion with no retry/backoff, unlike every other pipeline-readiness check
   in the same function (which all use the existing `pipeline.wait_for(...)` retry
   helper). A single edge-published ground-truth message racing against storage-writer's
   consumption could trip this even under normal, transient consumer-poll jitter —
   independent of whatever `drain_seconds` is set to, since this check runs *before* the
   drain wait.

**Fixes applied:**

1. `config/experiments/smoke.json`: raised `drain_seconds` from `15` to `60`. Left
   `measurement_seconds` (30) and `central_window_seconds`/`central_watermark_seconds`
   (5s/5s) unchanged — the measurement-span check was never the failing step, and the
   window/watermark granularity is closer to a "shape of the check" parameter than a pure
   test-harness timeout, so it was left alone in favor of the more surgical fix.
2. `scripts/run_experiments.py`: replaced the one-shot ground-truth assertion with the
   same `pipeline.wait_for(...)` retry pattern already used for the event-span and
   central-window checks, bounded by the case's own `drain_seconds`:

   ```python
   if case.configuration["scenario"] != "none":
       drain = float(case.configuration["drain_seconds"])
       pipeline.wait_for(
           "ground truth persisted",
           lambda: pipeline.truth_count(case.experiment_id) >= 1,
           drain,
       )
   ```

   This is a test-harness robustness fix (how long the runner waits for a true condition),
   not a change to what is measured, what seeds are used, or any model/detector behavior.
   No existing test asserted the old one-shot-check behavior (checked
   `tests/unit/test_experiment_runner.py` before editing); the full suite (125 tests)
   passes unchanged after both fixes.

**Suggested follow-up for a maintainer:** If core/ablations ever move to
`--force-recreate`-per-case on slower/more contended hardware, the same fixed-startup-cost
problem could in principle recur there too, just with more absolute margin today. Worth
keeping an eye on if `core`/`ablations` timing failures ever show up.
