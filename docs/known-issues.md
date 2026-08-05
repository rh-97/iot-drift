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
