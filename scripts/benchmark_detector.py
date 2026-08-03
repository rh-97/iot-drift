#!/usr/bin/env python3
"""Measure the current detector against synthetic ground truth without tuning signals."""

from __future__ import annotations

import argparse
import json
import sys
from collections import Counter, defaultdict
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from apps.central_processor.classifier import ConsensusClassifier, JoinedRecord
from apps.central_processor.config import CentralConfig
from apps.edge_node.config import EdgeConfig, FEATURE_NAMES, SCENARIOS
from apps.edge_node.detectors import DetectorBank
from apps.edge_node.signals import SignalGenerator


EXPECTED_LABELS = {
    "none": "normal",
    "local": "local_drift",
    "global": "global_drift",
    "mixed": "mixed_drift",
}
START = datetime(2026, 1, 1, tzinfo=timezone.utc)


def simulate_trial(
    *,
    scenario: str,
    seed: int,
    duration_seconds: int,
    drift_start_seconds: int,
    sample_rate_hz: int,
    expected_nodes: int = 4,
    window_seconds: int = 10,
) -> list[dict[str, Any]]:
    experiment_id = f"benchmark-{scenario}-{seed}"
    configs = [
        EdgeConfig(
            node_id=f"node_{number}",
            expected_nodes=expected_nodes,
            experiment_id=experiment_id,
            sample_rate_hz=sample_rate_hz,
            random_seed=seed + number * 10_007,
            scenario=scenario,
            drift_start_seconds=drift_start_seconds,
        )
        for number in range(1, expected_nodes + 1)
    ]
    generators = [SignalGenerator(config) for config in configs]
    detectors = [DetectorBank(config) for config in configs]
    classifier = ConsensusClassifier(
        CentralConfig(expected_nodes=expected_nodes, window_seconds=window_seconds)
    )
    records: list[JoinedRecord] = []
    decisions: list[dict[str, Any]] = []
    samples_per_window = sample_rate_hz * window_seconds

    for sample in range(duration_seconds * sample_rate_hz):
        elapsed = sample / sample_rate_hz
        for node_index, (generator, detector) in enumerate(zip(generators, detectors)):
            values = generator.values_at(elapsed)
            for feature in FEATURE_NAMES:
                result = detector.update(feature, values[feature])
                records.append(
                    JoinedRecord(
                        node_id=configs[node_index].node_id,
                        source_event_id=f"{node_index}-{sample}",
                        sequence=sample,
                        feature=feature,
                        observed_value=values[feature],
                        baseline_estimate=result.baseline_estimate,
                        drift_detected=result.drift_detected,
                    )
                )
        if (sample + 1) % samples_per_window:
            continue
        window_end_seconds = (sample + 1) / sample_rate_hz
        window_end = START + timedelta(seconds=window_end_seconds)
        event = classifier.classify(
            experiment_id,
            window_end - timedelta(seconds=window_seconds),
            window_end,
            records,
        )
        expected = (
            EXPECTED_LABELS[scenario]
            if scenario != "none" and window_end_seconds > drift_start_seconds
            else "normal"
        )
        decisions.append(
            {
                "window_end_seconds": window_end_seconds,
                "expected": expected,
                "observed": event["classification"],
            }
        )
        records = []
    return decisions


def benchmark(
    *,
    trials: int = 3,
    duration_seconds: int = 180,
    drift_start_seconds: int = 60,
    sample_rate_hz: int = 5,
    expected_nodes: int = 4,
) -> dict[str, Any]:
    if trials < 1 or sample_rate_hz < 1 or expected_nodes < 1:
        raise ValueError("trials, sample rate, and expected nodes must be positive")
    if not 0 < drift_start_seconds < duration_seconds:
        raise ValueError("drift start must be inside the simulated duration")

    confusion: Counter[tuple[str, str]] = Counter()
    trial_reports = []
    for scenario in SCENARIOS:
        for trial in range(trials):
            seed = 70_001 + trial * 1_003
            decisions = simulate_trial(
                scenario=scenario,
                seed=seed,
                duration_seconds=duration_seconds,
                drift_start_seconds=drift_start_seconds,
                sample_rate_hz=sample_rate_hz,
                expected_nodes=expected_nodes,
            )
            for decision in decisions:
                confusion[(decision["expected"], decision["observed"])] += 1
            target = EXPECTED_LABELS[scenario]
            correct_after_drift = [
                decision["window_end_seconds"]
                for decision in decisions
                if decision["expected"] == target and decision["observed"] == target
            ]
            trial_reports.append(
                {
                    "scenario": scenario,
                    "seed": seed,
                    "windows": len(decisions),
                    "correct_windows": sum(
                        decision["expected"] == decision["observed"]
                        for decision in decisions
                    ),
                    "detection_delay_seconds": (
                        round(min(correct_after_drift) - drift_start_seconds, 3)
                        if scenario != "none" and correct_after_drift
                        else None
                    ),
                }
            )

    labels = sorted({label for pair in confusion for label in pair})
    total = sum(confusion.values())
    correct = sum(count for (expected, observed), count in confusion.items() if expected == observed)
    per_label: dict[str, dict[str, float | int | None]] = {}
    for label in labels:
        true_positive = confusion[(label, label)]
        expected_count = sum(count for (expected, _), count in confusion.items() if expected == label)
        observed_count = sum(count for (_, observed), count in confusion.items() if observed == label)
        per_label[label] = {
            "support": expected_count,
            "precision": round(true_positive / observed_count, 6) if observed_count else None,
            "recall": round(true_positive / expected_count, 6) if expected_count else None,
        }

    matrix: dict[str, dict[str, int]] = defaultdict(dict)
    for expected in labels:
        for observed in labels:
            matrix[expected][observed] = confusion[(expected, observed)]
    normal_total = sum(count for (expected, _), count in confusion.items() if expected == "normal")
    normal_false_alarms = sum(
        count
        for (expected, observed), count in confusion.items()
        if expected == "normal" and observed != "normal"
    )
    return {
        "settings": {
            "trials": trials,
            "duration_seconds": duration_seconds,
            "drift_start_seconds": drift_start_seconds,
            "sample_rate_hz": sample_rate_hz,
            "expected_nodes": expected_nodes,
        },
        "window_count": total,
        "accuracy": round(correct / total, 6) if total else None,
        "normal_false_alarm_rate": (
            round(normal_false_alarms / normal_total, 6) if normal_total else None
        ),
        "confusion_matrix": dict(matrix),
        "per_label": per_label,
        "trials": trial_reports,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trials", type=int, default=3)
    parser.add_argument("--duration-seconds", type=int, default=180)
    parser.add_argument("--drift-start-seconds", type=int, default=60)
    parser.add_argument("--sample-rate-hz", type=int, default=5)
    parser.add_argument("--expected-nodes", type=int, default=4)
    args = parser.parse_args()
    try:
        report = benchmark(
            trials=args.trials,
            duration_seconds=args.duration_seconds,
            drift_start_seconds=args.drift_start_seconds,
            sample_rate_hz=args.sample_rate_hz,
            expected_nodes=args.expected_nodes,
        )
    except ValueError as exc:
        parser.error(str(exc))
    print(json.dumps(report, indent=2, sort_keys=True))


if __name__ == "__main__":
    main()
