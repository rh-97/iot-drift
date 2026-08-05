# Generated experiment report

> **Preliminary results:** The proposed-run timeline exports contain no central-attention `global_score`, `threshold`, or `attention_weights` values. Verify the persisted central model on the M3 before using these artifacts to draw conclusions about attention. If attention ran, regenerate the exports; if the rules model ran instead, replace the affected proposed and attention-ablation runs.

Completed runs included: 113.

Values are descriptive measurements; interpretation must follow the frozen methodology and should not claim that the proposed model is better unless the paired results support it.

## Performance and system summary

| Case Name | Model | Runs | Central Drift F1 Mean | Central Accuracy Mean | Central Delay Ms Mean | Telemetry Throughput Mean | Freshness P95 Ms Mean | System Memory Peak Mib Mean |
|---|---|---|---|---|---|---|---|---|
| vae-attention-frozen-global | vae+attention | 3 | 1.0 | 1.0 | 6957.0 | 40.016837 | 223.450667 | 3040.560667 |
| vae-attention-frozen-none | vae+attention | 3 | — | 0.666667 | — | 40.013695 | 223.336 | 3006.499333 |
| vae-attention-gated-global | vae+attention | 3 | 1.0 | 1.0 | 7437.333333 | 40.017503 | 223.976 | 2782.076667 |
| vae-attention-gated-none | vae+attention | 3 | — | 0.538462 | — | 40.015437 | 223.409667 | 2921.24 |
| vae-rules-frozen-global | vae+rules | 3 | 1.0 | 1.0 | 7289.666667 | 40.016077 | 225.166 | 2791.48 |
| baseline-correlation-global-gradual | adwin+rules | 5 | 0.285715 | 0.5 | — | 40.013907 | 221.9816 | 3058.7172 |
| baseline-correlation-local-step | adwin+rules | 5 | 0.285715 | 0.533333 | 53313.0 | 40.016962 | 221.624 | 3141.8716 |
| baseline-mean-global-gradual | adwin+rules | 5 | 1.0 | 0.816667 | 25576.6 | 40.017379 | 221.7564 | 3164.9536 |
| baseline-mean-global-step | adwin+rules | 5 | 1.0 | 0.8 | 7845.4 | 40.012281 | 221.3958 | 3200.3752 |
| baseline-mean-local-step | adwin+rules | 5 | 0.923636 | 0.9 | 8111.8 | 40.019898 | 221.6236 | 3000.4804 |
| baseline-mean-mixed-step | adwin+rules | 5 | 0.941818 | 0.866667 | 7542.2 | 40.023422 | 221.8126 | 2954.6804 |
| baseline-none | adwin+rules | 5 | — | 0.892308 | — | 40.020725 | 223.1252 | 2846.8836 |
| baseline-variance-global-step | adwin+rules | 5 | 0.56 | 0.5 | — | 40.023118 | 221.5156 | 3028.642 |
| baseline-variance-local-step | adwin+rules | 5 | 0.488096 | 0.633333 | 42532.5 | 40.015892 | 221.4686 | 2923.3956 |
| proposed-correlation-global-gradual | vae+attention | 5 | 0.86 | 0.516667 | 69080.0 | 40.012371 | 223.8106 | 3154.1964 |
| proposed-correlation-local-step | vae+attention | 5 | 0.923636 | 0.75 | 29596.2 | 40.015454 | 223.2282 | 3208.4336 |
| proposed-mean-global-gradual | vae+attention | 5 | 1.0 | 0.933334 | 25234.4 | 40.017583 | 223.4422 | 3093.584 |
| proposed-mean-global-step | vae+attention | 5 | 1.0 | 1.0 | 8847.8 | 40.013192 | 223.6936 | 3189.7036 |
| proposed-mean-local-step | vae+attention | 5 | 1.0 | 0.65 | 7886.75 | 40.0178 | 223.1494 | 3075.4472 |
| proposed-mean-mixed-step | vae+attention | 5 | 1.0 | 0.8 | 7431.4 | 40.014404 | 223.3016 | 3126.0488 |
| proposed-none | vae+attention | 5 | — | 0.584616 | — | 40.023211 | 223.6154 | 2943.3712 |
| proposed-variance-global-step | vae+attention | 5 | 0.981818 | 0.516667 | 67347.0 | 40.015365 | 223.1742 | 3130.7284 |
| proposed-variance-local-step | vae+attention | 5 | 0.881818 | 0.716667 | 25953.2 | 40.01282 | 222.8736 | 3274.5804 |
| baseline-correlation-global | adwin+rules | 1 | — | 0.666667 | — | 8.06634 | 223.117 | 2440.586 |
| baseline-mean-global | adwin+rules | 1 | 1.0 | 0.666667 | — | 8.059393 | 225.91 | 2083.77 |
| baseline-none | adwin+rules | 1 | — | 1.0 | — | 8.073394 | 218.497 | 2006.25 |
| baseline-variance-global | adwin+rules | 1 | — | 0.666667 | — | 8.072425 | 223.321 | 2257.412 |
| proposed-correlation-global | vae+attention | 1 | — | 0.666667 | — | 8.073524 | 222.545 | 1874.12 |
| proposed-mean-global | vae+attention | 1 | 0.666667 | 0.666667 | 11967.0 | 8.075948 | 835.493 | 1754.56 |
| proposed-none | vae+attention | 1 | — | 1.0 | — | 7.740437 | 227.274 | 1970.02 |
| proposed-variance-global | vae+attention | 1 | — | 0.666667 | — | 8.065313 | 221.595 | 1833.432 |
