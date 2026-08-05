# M3 experiment runbook for the assisting AI agent

## Objective and non-negotiable output

Run the frozen study without tuning final seeds, preserve every completed result, and
finish with report tables, PNG/PDF figures, and a compressed archive. The primary output
is `results/iot-drift-final-results.tar.gz`. Do not claim model superiority before
inspecting the generated paired deltas.

This runbook assumes the final tooling PR has been merged into remote `master`.

## 1. Machine preparation

In Docker Desktop allocate 8 GiB memory and preferably 8 CPUs. Keep at least 20 GiB free.
If containers are killed for memory despite this allocation, increase Docker memory to
10 GiB; do not reduce model sizes or edit the frozen matrices.

Clone and verify the revision:

```bash
mkdir -p ~/Projects
cd ~/Projects
git clone https://github.com/rh-97/iot-drift.git
cd iot-drift
git checkout master
git pull --ff-only origin master
git status --short --branch
```

The worktree must be clean. Do not run experiments from an uncommitted code change.

## 2. Python environment

```bash
conda env create --file environment.yml
conda activate iot-drift
which python
python --version
```

If the environment already exists:

```bash
conda env update --name iot-drift --file environment.yml
conda activate iot-drift
```

Expected Python is 3.11. If activation selects another interpreter, use the absolute
environment Python shown by `conda env list` for every command. Do not use a system
Python 2.7/3.13 substitute.

Create local defaults without changing model parameters:

```bash
cp .env.example .env
```

## 3. Verification stage

```bash
python scripts/run_m3_study.py verify
```

This checks Python dependencies, Docker memory, disk space, Git revision, all tests,
Compose configuration, and matrix expansion. Expected matrix counts are:

```text
smoke: 8
core: 90
ablations: 15
```

Do not continue unless the command ends with:

```text
M3 study stage 'verify' completed successfully.
```

## 4. Smoke stage

```bash
python scripts/run_m3_study.py smoke
```

This builds all project images and runs paired no-drift, mean, variance, and correlation
checks using development seed 9001. It stops Compose services afterward but preserves
volumes. Expected final message:

```text
M3 study stage 'smoke' completed successfully.
```

Confirm eight completed runs:

```bash
python -c "import json; d=json.load(open('results/experiments/smoke/manifest.json')); print(sum(v['status']=='completed' for v in d['runs'].values()))"
```

Expected output: `8`.

If smoke fails, inspect `error` in the failed run JSON and Docker logs. Do not edit final
seeds or silently remove data. After correcting an external problem, rerun the same stage:
`--resume` preserves the failed attempt and uses a fresh retry ID/checkpoint. Any code
correction must still be committed and reviewed first.

## 5. Final stage

The final stage can take approximately 6–9 hours. Run it in a persistent SSH session
such as `tmux` so a network interruption does not kill the process. Install it once if
needed with `brew install tmux`, then run:

```bash
tmux new -s iot-drift
cd ~/Projects/iot-drift
conda activate iot-drift
caffeinate -dimsu python scripts/run_m3_study.py final
```

Detach from tmux with `Ctrl-b`, then `d`. Reattach with:

```bash
tmux attach -t iot-drift
```

The stage requires the completed smoke manifest, runs 90 core and 15 ablation cases,
generates the report, and creates the archive. Expected final message:

```text
M3 study stage 'final' completed successfully.
```

Do not interrupt the active runner. Monitoring is safe from a second terminal:

```bash
docker compose ps
docker stats
```

## 6. Required deliverables

Verify these paths exist:

```text
results/experiments/core/runs/                  90 JSON results
results/experiments/ablations/runs/             15 JSON results
results/experiments/report/tables/               CSV and Markdown tables
results/experiments/report/figures/              PNG and PDF figures
results/experiments/report/report_summary.md
results/experiments/report/report_manifest.json
results/iot-drift-final-results.tar.gz
```

Check the report manifest:

```bash
python -c "import json; print(json.dumps(json.load(open('results/experiments/report/report_manifest.json')), indent=2))"
```

Warnings about missing core or timeline runs are unacceptable for the final handoff.
Numerically poor performance is a valid result and must not be hidden.

## 7. Regenerate reports without rerunning experiments

```bash
python scripts/run_m3_study.py report
```

This reads portable JSON results; the pipeline and database do not need to be running.

## 8. Handoff

Provide the primary agent/user with:

1. `results/iot-drift-final-results.tar.gz`.
2. The exact Git revision from `git rev-parse HEAD`.
3. The final three manifest status counts.
4. Any warnings from `report_manifest.json`.
5. Observed Docker memory pressure, restarts, or abnormal lag.

Do not commit raw `results/` automatically. Selected tables and figures will be reviewed
before a separate results branch is created.
