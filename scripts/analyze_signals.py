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


def bucketed(values: list[float], size: int) -> list[float]:
    return [
        statistics.fmean(values[start : start + size])
        for start in range(0, len(values), size)
        if len(values[start : start + size]) == size
    ]


def pairwise_correlations(series: list[list[float]]) -> list[float]:
    return [statistics.correlation(left, right) for left, right in combinations(series, 2)]


def range_summary(values: list[float]) -> dict[str, float]:
    return {"minimum": round(min(values), 6), "maximum": round(max(values), 6)}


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
    for sample in range(sample_count):
        elapsed = sample / sample_rate_hz
        for node_index, generator in enumerate(generators):
            values = generator.values_at(elapsed)
            for feature in FEATURE_NAMES:
                series[feature][node_index].append(values[feature])

    feature_reports: dict[str, Any] = {}
    for feature, raw in series.items():
        one_second = [bucketed(node, sample_rate_hz) for node in raw]
        ten_seconds = [bucketed(node, sample_rate_hz * 10) for node in raw]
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
        }
    return {
        "duration_seconds": duration_seconds,
        "sample_rate_hz": sample_rate_hz,
        "expected_nodes": expected_nodes,
        "features": feature_reports,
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
