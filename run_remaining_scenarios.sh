#!/usr/bin/env bash
# run_remaining_scenarios.sh
# Runs edge simulation → Spark analytics → visualize for scenarios 2a, 2b, 2c
set -e

CONDA_ENV="stream_mvd"

for scenario in 2a 2b 2c; do
    echo ""
    echo "════════════════════════════════════════════════════════"
    echo "  SCENARIO $scenario"
    echo "════════════════════════════════════════════════════════"

    # Ensure broker is empty before each run
    rm -f stream_data/*.json

    echo "[1/3] Running edge simulation (90s)..."
    conda run -n $CONDA_ENV python edge_runners.py --scenario "$scenario" --duration 90

    echo "[2/3] Running PySpark analytics..."
    conda run -n $CONDA_ENV python spark_correlation.py

    echo "[3/3] Generating visuals..."
    conda run -n $CONDA_ENV python visualize.py

    echo "  ✅ Scenario $scenario complete."
done

echo ""
echo "════════════════════════════════════════════════════════"
echo "  ALL SCENARIOS COMPLETE"
echo "════════════════════════════════════════════════════════"
echo "Output files:"
ls heatmap_*.png timeseries_*.png 2>/dev/null || true
