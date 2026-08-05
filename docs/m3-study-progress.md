# M3 study progress log

Status snapshot written 2026-08-05T10:42Z, for handoff to whoever (human or agent) picks
this up next. This is a running record of an in-progress execution of
`docs/m3-experiment-runbook.md` on this machine. If you're a fresh agent starting from
this file: read `docs/m3-experiment-runbook.md` first for the full procedure, then this
file for what's already been done and what's left.

## Where things stand right now

| Stage | Status |
|---|---|
| Machine prep (conda env, tmux, disk space) | Done |
| `verify` | Passed |
| `smoke` | Passed (8/8), after fixing 3 bugs — see below |
| `final` (90 core + 15 ablations + report + archive) | **Running now**, started 2026-08-05T10:31:00Z in tmux session `iot-drift` on this machine |
| Final deliverable verification | Not started — blocked on `final` completing |

**Branch:** `codex/final-experiment-tooling`
**Current HEAD:** `33d440d9c058276dbf8a379f0d3b906070186e00`
**Worktree:** clean, 3 commits ahead of `origin/codex/final-experiment-tooling` as of this
writing (`d9ea445`, `4b0255d`, `33d440d`) — these are the three bug fixes below, already
pushed to origin as of this snapshot (confirm with `git log origin/codex/final-experiment-tooling
--oneline -5`).

## How to check on the running final stage

The study is running inside a detached tmux session named `iot-drift`, with `caffeinate
-dimsu` wrapping it to prevent the machine from sleeping:

```bash
tmux attach -t iot-drift          # reattach to see live output (Ctrl-b d to detach again)
tail -f /tmp/iot-drift-final-stage.log   # or just tail the mirrored log file
```

Progress snapshot (90 core cases total, 15 ablations total) — check current counts with:

```bash
python3 -c "import json; d=json.load(open('results/experiments/core/manifest.json')); print(sum(v['status']=='completed' for v in d['runs'].values()), '/ 90 core')"
python3 -c "import json; d=json.load(open('results/experiments/ablations/manifest.json')); print(sum(v['status']=='completed' for v in d['runs'].values()), '/ 15 ablations')" 2>/dev/null || echo "ablations not started yet"
```

As of this writing: 3/90 core completed, ablations not yet reached (core runs before
ablations). Estimated completion: roughly 5-7 hours from the 10:31Z start based on
observed per-case timing during smoke (see below), with the runbook's own documented
estimate of 6-9 hours as the outer bound. **Do not kill the tmux session or interrupt the
process.** If it does get interrupted for any reason, per the runbook: just rerun
`python scripts/run_m3_study.py final` again (same command) — the experiment runner's
`--resume` behavior picks up from the completed-run manifest and only re-runs what's
missing or failed; it does not restart cleared or re-run already-completed cases.

## Do not, while this is running or after

- Do not run `docker compose down -v` or delete any named Docker volume.
- Do not delete anything under `results/`.
- Do not push `results/` to git — it's gitignored and the runbook says raw results are
  reviewed and pushed separately later, not automatically.
- Do not edit `config/experiments/core.json` or `config/experiments/ablations.json` —
  those are the frozen matrices; only `smoke.json` needed fixing (see below), and it's
  disposable/non-scored by design.

## Three bugs found and fixed to get `smoke` passing

Full root-cause detail, evidence, and rejected alternatives for all three are in
**`docs/known-issues.md`** — read that file for the complete story. Summary:

1. **`d9ea445`** — `config/experiments/smoke.json` set `attention_warmup_windows: 2`,
   but `apps/central_processor/config.py` validation requires `>= 3` (unconditionally,
   even for non-attention `rules` cases). This crashed every smoke case's
   `central-processor` container. Fixed by changing smoke's value to `3`, matching
   `core.json`/`ablations.json` (which already used `3`). Confirmed via git history that
   this bug predates this branch — it's present on `origin/master` too and has likely
   never been exercised successfully before.

2. **`4b0255d`** — Two related timing issues, found after fix #1:
   - `smoke.json`'s `drain_seconds: 15` didn't leave enough margin for a freshly
     `--force-recreate`d `central-processor` to close its first streaming window on this
     hardware (fixed JVM/Spark startup cost doesn't shrink with a smaller window, so
     smoke's tight absolute budget suffered more than core/ablations' looser one).
     Raised to `60`.
   - Independently, `scripts/run_experiments.py`'s ground-truth-persisted check was a
     one-shot assertion with no retry, unlike every other readiness check in the same
     function. Switched it to use the existing `wait_for` retry helper.
   - Verified before treating this as a matrix bug: checked Kafka consumer lag
     (`iot-storage-writer-v1`, `LAG=0` everywhere) to rule out backlog from the earlier
     crash-looping attempt, and confirmed `central-processor`'s Spark source uses
     `startingOffsets: latest` with a fresh per-experiment checkpoint (can't be reading
     stale backlog).

3. **`33d440d`** — The most significant one. `apps/edge_node/Dockerfile` runs as a
   non-root `app` user but never created/`chown`'d `/opt/iot-drift/models` (the mount
   point of the named volume `edge-models`) before dropping privileges — unlike
   `apps/central_processor/Dockerfile`, which does this correctly for its own checkpoint
   volume. Docker initialized that volume as `root:root`, so every VAE checkpoint save
   (`apps/edge_node/vae.py:_save_checkpoint`) failed with `PermissionError`, crash-looping
   the edge container every ~12-13 seconds — below `drift_start_seconds` in every
   scenario, so ground truth could never be published. **This affects every
   `edge_model=vae` case in every matrix** (smoke, core, ablations), not just smoke — it
   was silently corrupting/restarting the online VAE detector's state on every single
   `proposed-*` run until fixed. Fixed the Dockerfile going forward and repaired the
   ownership of the already-existing `iot-edge-models` volume in place (`chown`, not
   delete-and-recreate, per the no-delete-volumes constraint), then verified with a
   direct write test against the rebuilt image and the real volume.

All three fixes were verified against the full test suite (125 tests, all passing) before
being applied to a live run, and `smoke` was rerun to a clean 8/8 pass after fix #3.

## What's left once `final` completes

Per `docs/m3-experiment-runbook.md` section 6 ("Required deliverables") and section 8
("Handoff"):

1. Confirm `results/experiments/core/runs/` has 90 JSON results and
   `results/experiments/ablations/runs/` has 15.
2. Confirm `results/experiments/report/` has tables, figures, `report_summary.md`, and
   `report_manifest.json` — and that `report_manifest.json` has **no** warnings about
   missing core/timeline runs (the runbook says these are unacceptable for handoff).
3. Confirm `results/iot-drift-final-results.tar.gz` exists and check its size.
4. Check for Docker memory pressure, container restarts, or abnormal lag — e.g.
   `docker inspect --format '{{.RestartCount}}' <container>` for each service, and the
   per-run resource-sampler data already embedded in each result JSON
   (`resources.system` / `resources.containers`) rather than needing to have watched
   `docker stats` live throughout the run.
5. Stop Docker Compose services (preserving volumes, as the stage itself already does at
   the end) and confirm they're stopped.
6. Report: git revision, the three manifest completion counts (smoke/core/ablations),
   `report_manifest.json` warnings (if any), archive path and size, any resource/restart
   anomalies, and a clear SUCCESS/INCOMPLETE verdict.

Per explicit instruction from the user: **do not push anything further to the remote
branch beyond this progress snapshot without their approval**, and do not commit
`results/` automatically — selected tables/figures get reviewed and pushed to a separate
results branch later, by the user, not autonomously.
