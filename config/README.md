# Configuration

Node identities, feature baselines, sampling rates, detector choices, and drift
scenarios are stored here as readable configuration rather than embedded in code.

`reliability_scenarios.json` defines the validation rate, drift timing, ground-truth
labels, and fault cases used by `scripts/validate_pipeline.py`. Classification outcomes
are reported as model measurements; they do not decide whether the transport pipeline
passes its reliability checks.

Secrets do not belong here. Local secrets are loaded from `.env`, which is ignored by
Git; `.env.example` documents the required names.

`experiments/` contains versioned matrices for the model comparison runner. The smoke
matrix only verifies execution. The core matrix is the paired baseline/proposed study,
and the ablation matrix separates the effects of the VAE, attention classifier and
gated continual updates. The frozen matrices expand to 8 smoke, 90 core, and 15
ablation runs. Final seeds must not be changed after results are observed.
