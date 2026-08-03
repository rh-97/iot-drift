from __future__ import annotations

import argparse
import json
import sys
import statistics
from itertools import combinations
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from apps.edge_node.config import EdgeConfig, FEATURE_NAMES
from apps.edge_node.signals import SignalGenerator


LEGACY_PERIOD_SECONDS = {
    "temperature_c": 60,
    "vibration_rms": 5,
    "humidity_pct": 120,
}


def bucketed(values: list[float], size: int) -> list[float]:
    return [
        statistics.fmean(values[start : start + size])
        for start in range(0, len(values), size)
        if len(values[start : start + size]) == size
    ]


def pairwise_correlations(series: list[list[float]]) -> list[float]:
    return [statistics.correlation(left, right) for left, right in combinations(series, 2)]


def range_summary(values: list[float]) -> dict[str, float | None]:
    if not values:
        return {"minimum": None, "maximum": None}
    return {"minimum": round(min(values), 6), "maximum": round(max(values), 6)}


def rolling_stddev(values: list[float], size: int) -> list[float]:
    return [
        statistics.pstdev(values[start : start + size])
        for start in range(0, len(values), size)
        if len(values[start : start + size]) == size
    ]


def analyze(
    *,
    duration_seconds: int = 600,
    sample_rate_hz: int = 10,
    expected_nodes: int = 4,
) -> dict[str, Any]:
    sample_count = duration_seconds * sample_rate_hz
    generators = [
        SignalGenerator(
            EdgeConfig(
                node_id=f"node_{number}",
                expected_nodes=expected_nodes,
                sample_rate_hz=sample_rate_hz,
                random_seed=number * 101,
            )
        )
        for number in range(1, expected_nodes + 1)
    ]
    series = {
        feature: [[] for _ in generators]
        for feature in FEATURE_NAMES
    }
    previous_regimes = [generator.current_regime for generator in generators]
    regime_transitions = [0 for _ in generators]
    for sample in range(sample_count):
        elapsed = sample / sample_rate_hz
        for node_index, generator in enumerate(generators):
            values = generator.values_at(elapsed)
            if generator.current_regime != previous_regimes[node_index]:
                regime_transitions[node_index] += 1
                previous_regimes[node_index] = generator.current_regime
            for feature in FEATURE_NAMES:
                series[feature][node_index].append(values[feature])

    feature_reports: dict[str, Any] = {}
    for feature, raw in series.items():
        one_second = [bucketed(node, sample_rate_hz) for node in raw]
        ten_seconds = [bucketed(node, sample_rate_hz * 10) for node in raw]
        rolling_volatility = [
            rolling_stddev(node, sample_rate_hz * 10) for node in raw
        ]
        legacy_lag = LEGACY_PERIOD_SECONDS[feature] * sample_rate_hz
        feature_reports[feature] = {
            "node_mean_range": range_summary([statistics.fmean(node) for node in raw]),
            "raw_stddev_range": range_summary([statistics.pstdev(node) for node in raw]),
            "one_second_stddev_range": range_summary(
                [statistics.pstdev(node) for node in one_second]
            ),
            "ten_second_stddev_range": range_summary(
                [statistics.pstdev(node) for node in ten_seconds]
            ),
            "raw_pairwise_correlation_range": range_summary(
                pairwise_correlations(raw)
            ),
            "ten_second_pairwise_correlation_range": range_summary(
                pairwise_correlations(ten_seconds)
            ),
            "lag_one_correlation_range": range_summary(
                [statistics.correlation(node[:-1], node[1:]) for node in raw]
            ),
            "legacy_period_correlation_range": range_summary(
                [
                    statistics.correlation(node[:-legacy_lag], node[legacy_lag:])
                    for node in raw
                    if len(node) > legacy_lag
                ]
            ),
            "rolling_10s_volatility_ratio_range": range_summary(
                [max(node) / max(min(node), 1e-12) for node in rolling_volatility]
            ),
        }
    node_reports = []
    for node_index in range(expected_nodes):
        node_reports.append(
            {
                "node_id": f"node_{node_index + 1}",
                "regime_transitions": regime_transitions[node_index],
                "temperature_vibration_correlation": round(
                    statistics.correlation(
                        series["temperature_c"][node_index],
                        series["vibration_rms"][node_index],
                    ),
                    6,
                ),
                "temperature_humidity_correlation": round(
                    statistics.correlation(
                        series["temperature_c"][node_index],
                        series["humidity_pct"][node_index],
                    ),
                    6,
                ),
            }
        )
    return {
        "duration_seconds": duration_seconds,
        "sample_rate_hz": sample_rate_hz,
        "expected_nodes": expected_nodes,
        "features": feature_reports,
        "nodes": node_reports,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description="Measure synthetic edge-signal realism.")
    parser.add_argument("--duration-seconds", type=int, default=600)
    parser.add_argument("--sample-rate-hz", type=int, default=10)
    parser.add_argument("--expected-nodes", type=int, default=4)
    args = parser.parse_args()
    if min(args.duration_seconds, args.sample_rate_hz, args.expected_nodes) < 1:
        parser.error("duration, sample rate, and expected nodes must be positive")
    print(
        json.dumps(
            analyze(
                duration_seconds=args.duration_seconds,
                sample_rate_hz=args.sample_rate_hz,
                expected_nodes=args.expected_nodes,
            ),
            indent=2,
            sort_keys=True,
        )
    )


if __name__ == "__main__":
    main()
