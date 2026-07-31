# Configuration

Node identities, feature baselines, sampling rates, detector choices, and drift
scenarios are stored here as readable configuration rather than embedded in code.

`reliability_scenarios.json` defines the validation rate, drift timing, classification
expectations, and fault cases used by `scripts/validate_pipeline.py`. Change this file to
tune a run without editing orchestration code.

Secrets do not belong here. Local secrets are loaded from `.env`, which is ignored by
Git; `.env.example` documents the required names.
