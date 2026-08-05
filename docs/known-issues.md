# Known issues

## Edge startup recreated the attention processor with rule defaults (fixed, critical)

**Status:** Fixed in `scripts/run_experiments.py`. A targeted M1 diagnostic on revision
`9c499b9` completed, but all four central rows used
`edge_consensus_with_central_statistics`; none contained `global_score`, a non-empty
`attention_weights` object, or a calibrated `threshold`. The exported JSON agreed with
the database, so this was model selection rather than result collection.

**Root cause:** the runner first started `central-processor` with the case-specific
`CENTRAL_MODEL=attention` environment, then started the edge services with a separate
`docker compose up` call. Each edge service declares `central-processor` as a dependency.
Without `--no-deps`, Compose recreated that already-healthy dependency using the second
call's edge-only overrides and local defaults. The resulting container showed
`CENTRAL_MODEL=rules`, default checkpoint paths, and 10-second windows even though the
result provenance recorded the intended attention overrides.

**Fix applied:** added `--no-deps` to the edge-service startup. Infrastructure and the
case-specific central processor are already started and health-checked explicitly, so
edge startup must not recreate either dependency. The portable central timeline now also
includes `model_name`, making model identity directly auditable beside attention scores,
thresholds, and weights. Regression tests assert that edge startup preserves the
explicit attention container and that timeline export retains the attention identity and
fields.

**Study implication:** every scored M3 case intended to use central attention must be
replaced after this fix: 45 core proposed runs and 12 attention ablations (57 total).
Rules cases remain valid. The M1 diagnostic is evidence only and must not be added to the
official report.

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

## Edge VAE checkpoint writes were blocked by a root-owned Docker volume (fixed, critical)

**Status:** Fixed in `apps/edge_node/Dockerfile` and by repairing the ownership of the
already-existing `iot-edge-models` named volume in place. This is the most significant of
the three issues found running this study: it silently breaks **every** run that uses
`edge_model=vae` — every `proposed-*` case in `smoke`, `core`, and `ablations` alike — not
just the smoke matrix.

**Symptom:** After the `drain_seconds` fix above, all 4 `baseline-*` (rules/adwin) smoke
cases and `proposed-none` (attention/vae, `scenario=none`) passed. But all 3 remaining
`proposed-*` cases (`scenario=global`) still failed identically, with:
`timed out after 60s waiting for ground truth persisted; last=False` — the same failure,
at the same wall, regardless of the timeout. That "no improvement at all from 4x more
time" pattern is what ruled out a timing-margin explanation and pointed at a hard
functional failure instead.

**Root cause, confirmed from `docker logs iot-edge-node-1`:** the container was
crash-looping every ~12-13 seconds:

```text
PermissionError: [Errno 13] Permission denied:
'/opt/iot-drift/models/exp-smoke-proposed-correlation-global-s9001-9421ab03-node_1.tmp.npz'
  ...
  File "apps/edge_node/service.py", line 59, in process_sample
    vae_result = self.vae.update(features) if self.vae is not None else None
  File "apps/edge_node/vae.py", line 109, in update
    self._save_checkpoint()
edge node stopped node=node_1 samples=24
edge node started node=node_1 ...   # restarts, elapsed clock resets to 0
```

`vae.update()` calls `_save_checkpoint()` (`apps/edge_node/vae.py`), which writes into
`VAE_MODEL_DIR=/opt/iot-drift/models` (`compose.yaml`). That path is the mount point of
the named volume `edge-models` (`iot-edge-models`, `compose.yaml` bottom `volumes:`
block). `apps/edge_node/Dockerfile` creates a non-root `app` user and switches to it with
`USER app`, but never creates or `chown`s `/opt/iot-drift/models` before that — unlike
`apps/central_processor/Dockerfile`, which does exactly this correctly for its own
checkpoint volume:

```dockerfile
RUN mkdir -p /opt/iot-drift/checkpoints \
    && chown -R 185:0 /opt/iot-drift
USER 185
```

Docker only copies a named volume's initial ownership/contents from the image directory
at that path *the first time the volume is created empty*. Since the edge image had no
pre-existing `/opt/iot-drift/models` directory, Docker initialized `iot-edge-models` as
`root:root`, mode `755` (confirmed directly: `docker run --rm -v iot-edge-models:/vol
alpine stat -c '%U:%G %a' /vol` → `root:root 755`). The non-root `app` user (confirmed
`uid=999(app) gid=999(app)` in the built image) can never write into it, so the very
first VAE checkpoint save always fails, permanently.

Because `_save_checkpoint()` runs on the online-learning update path with no exception
handling, the whole edge process crashes and restarts continuously. `elapsed_seconds` in
`apps/edge_node/service.py` is `time.monotonic() - started`, reset on every restart, and
each crash happened at ~12s (`samples=24` at 2 Hz) — before `drift_start_seconds=18`.
Ground truth is published once by `node_1` when `elapsed_seconds >= drift_start_seconds`
(`_ground_truth_is_due`), so it could never fire; the process never survives long enough
in a single lifetime. This is *independent of scenario* — `proposed-none` only "passed"
because it doesn't require a ground-truth check at all (its scenario is `none`) and
telemetry kept accumulating across repeated restarts (real timestamps, not reset by the
crash loop) fast enough to satisfy the telemetry-span and central-window checks anyway.
The crash loop itself was still happening for `proposed-none` too — just silently, with no
check sensitive enough to catch it. That means every `edge_model=vae` case across every
matrix has been running with a permanently broken, constantly-restarting online detector,
producing no persisted checkpoint and losing online-learning state every ~12 seconds.

**Fixes applied:**

1. `apps/edge_node/Dockerfile`: added the same pattern `central_processor/Dockerfile`
   already uses, before dropping to the non-root user:

   ```dockerfile
   RUN mkdir -p /opt/iot-drift/models && chown -R app:app /opt/iot-drift/models
   ```

   Rebuilt `iot-drift-edge:local` with `docker compose build edge-1` — this fixes the
   directory ownership for any *future* fresh volume.

2. The `iot-edge-models` volume already existed from before this session (with the wrong
   root ownership baked in), so the image fix alone would not retroactively repair it —
   Docker only does its image-directory-to-volume ownership copy on first initialization
   of an empty volume. Per instruction, Docker volumes and existing results must not be
   deleted, so instead of recreating the volume, its ownership was corrected in place
   without touching its (empty) contents:

   ```bash
   docker run --rm -v iot-edge-models:/vol alpine chown -R 999:999 /vol
   ```

   Verified directly afterward with a throwaway container using the real rebuilt image
   and the real volume:

   ```bash
   docker run --rm -v iot-edge-models:/opt/iot-drift/models --entrypoint python3 \
     iot-drift-edge:local -c "from pathlib import Path; \
     p = Path('/opt/iot-drift/models/permission-check.tmp'); p.write_text('ok'); \
     print(p.read_text()); p.unlink()"
   # -> write succeeded: ok
   ```

Neither fix touches an experiment matrix, a seed, or any model/detector parameter — it's
strictly an infrastructure/Dockerfile ownership fix, on par with the pattern already used
by `central_processor/Dockerfile`. The full test suite (125 tests) passes unchanged.

**Suggested follow-up for a maintainer:** This should have been caught by CI or a smoke
run long before now, since it breaks 100% of `proposed-*`/VAE cases; consider a minimal
container-level test that runs the edge image against a real (or freshly-initialized)
named volume and asserts a checkpoint write succeeds. Also worth auditing whether
`_save_checkpoint()` should catch and log write failures instead of letting them crash
the whole process — right now a single transient filesystem hiccup takes down the entire
edge node rather than just skipping that checkpoint.

## Report generation crashed with `ModuleNotFoundError: No module named 'scripts'` (fixed)

**Status:** Fixed in `scripts/generate_experiment_report.py`. Found after all 105
experiment cases (90 core + 15 ablations) completed successfully — the study itself was
fine; only the automated report step at the end of the `final` stage failed.

**Symptom:** `python scripts/run_m3_study.py final` ran every experiment case to
completion (0 failures) and reached the report step, then crashed:

```text
$ .../bin/python scripts/summarize_experiments.py        # succeeded, wrote CSVs
$ .../bin/python scripts/generate_experiment_report.py
Traceback (most recent call last):
  File "scripts/generate_experiment_report.py", line 14, in <module>
    from scripts.summarize_experiments import (
ModuleNotFoundError: No module named 'scripts'

M3 study stage 'final' failed: command failed with exit code 1
```

**Root cause:** unlike the other three issues, this one is specific to this branch —
`scripts/generate_experiment_report.py` doesn't exist on `origin/master` at all; it was
added in this branch's own `34091aa` ("feat(experiments): finalize drift study and
reporting"). It does `from scripts.summarize_experiments import (...)` — a package-style
import that requires the project root to be on `sys.path`. `run_m3_study.py` invokes it
as `subprocess.run([sys.executable, "scripts/generate_experiment_report.py"], cwd=ROOT)`
— running a script by path puts the *script's own directory* (`scripts/`) on
`sys.path[0]`, not the project root, so `scripts.summarize_experiments` can never resolve
that way. `scripts/summarize_experiments.py` has no such cross-module import, so it ran
fine standalone; only the report script broke.

This was not caught by the test suite because `tests/unit/test_experiment_report.py` and
`tests/unit/test_experiment_report_rendering.py` both import it as
`from scripts.generate_experiment_report import ...`, and `python -m unittest discover
-s tests` *does* put the project root on `sys.path`, so the same package-style import
that fails when the file is run directly as a script succeeds when it's imported as a
test dependency. Confirmed by grepping for the same pattern elsewhere
(`grep -rn "^from scripts\.\|^import scripts\." scripts/`) — this was the only
occurrence.

**Fix applied:** wrapped the import in a try/except so it works both ways instead of
picking one invocation style over the other:

```python
try:
    from scripts.summarize_experiments import (...)
except ImportError:
    from summarize_experiments import (...)
```

Verified both paths directly: `python scripts/generate_experiment_report.py --help`
(the standalone invocation `run_m3_study.py` uses) and the full test suite (125 tests)
both pass with this change.

**Suggested follow-up for a maintainer:** the cleaner long-term fix is probably to give
`scripts/` an `__init__.py` and have `run_m3_study.py` invoke report generation via
`python -m scripts.generate_experiment_report` instead of a bare script path, so there's
one canonical import style instead of a try/except straddling both. Left as a suggestion
rather than applied here, to keep this fix minimal and confined to the one broken import.

## Report figure rendering crashed on VAE rows still warming up (fixed)

**Status:** Fixed in `scripts/generate_experiment_report.py`. Found immediately after
fixing the `ModuleNotFoundError` above — same report step, next crash.

**Symptom:** `python scripts/run_m3_study.py report` (equivalently, the report step of
`final`) got past summarization into figure rendering, then crashed:

```text
File "scripts/generate_experiment_report.py", line 268, in timeline_figure
  axes[1].plot(times, [float(row["threshold"]) for row in neural], "--", label="Threshold")
TypeError: float() argument must be a string or a real number, not 'NoneType'
```

**Root cause:** this is expected, valid data being handled incorrectly, not corrupted
data. In `apps/edge_node/vae.py`, `OnlineVaeDetector.update()` sets `ready=True` as soon
as the sliding window fills (`len(self.window) >= vae_window_size`,
`_result_from_score(...)`), but the calibrated `threshold` isn't computed until
`_finish_calibration()` runs once `training_windows == vae_warmup_samples` — a later
point. So there's a real span of rows where `ready=True` (and therefore included by the
report's SQL export, which filters `WHERE ... AND ready`) but `threshold` is genuinely
`None` because calibration hasn't finished yet. `timeline_figure()`'s threshold plot line
called `float(row["threshold"])` unconditionally across every row in that span.

Notably, the same file already handles an analogous case correctly a few lines later —
`central_detections.global_score` is only present for the attention model, and the
existing code guards it: `score_rows = [(time, row) for time, row in zip(central_times,
central) if row.get("global_score") is not None]` before converting to float. The
`threshold` line just didn't get the same treatment. Checked all `float(row[...])` calls
in the file (`grep -n 'float(row\['`) — the other two (telemetry features, always
present per the event contract; `reconstruction_error`, always populated whenever
`ready=True` per `_result_from_score`) are safe as-is; only `threshold` needed the guard.

**Fix applied:** filtered to only the rows where `threshold` is not `None` before
plotting, mirroring the existing `global_score` guard's style exactly, rather than
introducing a new pattern:

```python
threshold_rows = [(time, row) for time, row in zip(times, neural) if row.get("threshold") is not None]
if threshold_rows:
    axes[1].plot(
        [item[0] for item in threshold_rows],
        [float(item[1]["threshold"]) for item in threshold_rows],
        "--",
        label="Threshold",
    )
```

The reconstruction-error line is left plotting every row unchanged (correct, since it's
always populated once `ready=True`) — only the threshold overlay now starts partway
through the timeline, at the point calibration actually finished, which is the accurate
picture rather than a crash or a fabricated pre-calibration value.

After this fix, `python scripts/run_m3_study.py report` completed successfully end to
end: 113 completed runs (8 smoke + 90 core + 15 ablations), 5 tables, 14 figures, and
`results/iot-drift-final-results.tar.gz` created. Full test suite (125 tests) still
passes.
