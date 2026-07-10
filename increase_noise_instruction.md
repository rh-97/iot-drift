# Update: Data Complexity & Robustness Upgrade
We need to evolve the simulation in `edge_runners.py` from a simple random baseline to a complex, real-world sensor signal. This will make our anomaly detection demo more defensible and mathematically rigorous.

### Your Tasks for `edge_runners.py`:

1.  **Redefine Data Generation:**
    Refactor the `run_edge_node` logic to generate a complex signal. Do not just use `random.normalvariate`. Instead, implement this additive signal model for every sensor reading:
    
    *   **Base:** `20.0`
    *   **Trend:** `0.01 * elapsed_time` (Simulating sensor wear or calibration drift).
    *   **Seasonality:** `2.0 * math.sin(2 * math.pi * elapsed_time / 20.0)` (Simulating periodic patterns).
    *   **Noise:** `random.gauss(0, 1.5)` (Increasing the variance to test algorithm robustness).
    *   **Drift:** If the scenario trigger is met, add the `+5.0` (or appropriate shift) to this total.

2.  **Tune the ADWIN Sensitivity:**
    The `river.drift.ADWIN()` detector should be initialized with a configurable `delta` parameter (e.g., `delta=0.05`). Expose this as a variable so I can easily experiment with how the algorithm handles this new, noisier signal.

3.  **Preserve Existing Logic:**
    *   You MUST maintain the existing `argparse` scenario logic ('1', '2a', '2b', '2c').
    *   You MUST maintain the modularity of the `publish_event` function.

4.  **Goal:**
    The generated data should now look like a vibrating, periodic wave with a slight upward tilt, rather than a flat line. This will allow us to demonstrate how ADWIN separates "signal" from "noise."

5.  **Git Protocol:**
    After applying these changes and verifying the data generation runs for 90 seconds, run:
    `git add edge_runners.py`
    `git commit -m "Phase 2b: Upgraded to complex signal model"`

**Action:** Implement these changes, test the output for 90 seconds to ensure the signal is periodic and noisy, and then confirm you are ready to proceed.