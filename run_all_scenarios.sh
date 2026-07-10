#!/usr/bin/env bash
# run_all_scenarios.sh
# Full pipeline for ALL 4 scenarios: edge → Spark → visualize
# Outputs go to ./visuals/scenario_{X}/
set -e

CONDA_ENV="stream_mvd"

for scenario in 1 2a 2b 2c; do
    echo ""
    echo "════════════════════════════════════════════════════════"
    echo "  SCENARIO $scenario"
    echo "════════════════════════════════════════════════════════"

    # Ensure broker is clean before each run
    rm -f stream_data/*.json

    echo "[1/3] Running edge simulation (90s)..."
    conda run -n $CONDA_ENV python edge_runners.py --scenario "$scenario" --duration 90

    echo "[2/3] Running PySpark analytics..."
    conda run -n $CONDA_ENV python spark_correlation.py

    echo "[3/3] Generating visuals → visuals/scenario_${scenario}/"
    conda run -n $CONDA_ENV python visualize.py

    echo "  ✅ Scenario $scenario complete."
done

echo ""
echo "════════════════════════════════════════════════════════"
echo "  ALL SCENARIOS COMPLETE"
echo "════════════════════════════════════════════════════════"
echo ""
echo "Output structure:"
find visuals/ -name "*.png" | sort
