from __future__ import annotations

import math
import statistics
from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timezone
from itertools import combinations
from typing import Any, Iterable
from uuid import NAMESPACE_URL, uuid5

from .config import CentralConfig


FEATURES = ("temperature_c", "vibration_rms", "humidity_pct")
MODEL_VERSION = "1.0.0"


@dataclass(frozen=True)
class JoinedRecord:
    node_id: str
    source_event_id: str
    sequence: int
    feature: str
    observed_value: float
    baseline_estimate: float | None
    drift_detected: bool

    @classmethod
    def from_mapping(cls, value: dict[str, Any]) -> "JoinedRecord":
        return cls(
            node_id=value["node_id"],
            source_event_id=value["source_event_id"],
            sequence=int(value["sequence"]),
            feature=value["feature"],
            observed_value=float(value["observed_value"]),
            baseline_estimate=(
                None
                if value.get("baseline_estimate") is None
                else float(value["baseline_estimate"])
            ),
            drift_detected=bool(value["drift_detected"]),
        )


class ConsensusClassifier:
    """Interpretable network classifier using edge votes and central statistics."""

    def __init__(self, config: CentralConfig) -> None:
        config.validate()
        self.config = config

    def classify(
        self,
        experiment_id: str,
        window_start: datetime,
        window_end: datetime,
        records: Iterable[JoinedRecord | dict[str, Any]],
    ) -> dict[str, Any]:
        prepared = [
            record
            if isinstance(record, JoinedRecord)
            else JoinedRecord.from_mapping(record)
            for record in records
        ]
        observed_nodes = sorted({record.node_id for record in prepared})
        availability = min(len(observed_nodes) / self.config.expected_nodes, 1.0)

        metrics: dict[str, dict[str, Any]] = {}
        drift_nodes_by_feature: dict[str, set[str]] = {}
        for feature in FEATURES:
            feature_records = [record for record in prepared if record.feature == feature]
            drift_nodes = self._corroborated_drift_nodes(feature, feature_records)
            drift_nodes_by_feature[feature] = drift_nodes
            metrics[feature] = self._feature_metrics(feature_records, drift_nodes)

        affected_nodes = sorted(set().union(*drift_nodes_by_feature.values()))
        affected_features = [
            feature for feature in FEATURES if drift_nodes_by_feature[feature]
        ]
        classification, confidence = self._network_classification(
            availability,
            affected_nodes,
            drift_nodes_by_feature,
        )
        event_id = uuid5(
            NAMESPACE_URL,
            f"iot-drift:{experiment_id}:{_format_utc(window_start)}:{_format_utc(window_end)}",
        )

        return {
            "schema_version": "1.0.0",
            "event_type": "central_detection",
            "event_id": str(event_id),
            "event_time": _format_utc(window_end),
            "experiment_id": experiment_id,
            "window_start": _format_utc(window_start),
            "window_end": _format_utc(window_end),
            "classification": classification,
            "confidence": round(confidence, 6),
            "expected_nodes": self.config.expected_nodes,
            "observed_nodes": len(observed_nodes),
            "input_event_count": len({record.source_event_id for record in prepared}),
            "affected_nodes": affected_nodes,
            "affected_features": affected_features,
            "model": {
                "name": "edge_consensus_with_central_statistics",
                "version": MODEL_VERSION,
                "parameters": {
                    "global_node_ratio": self.config.global_node_ratio,
                    "minimum_node_ratio": self.config.minimum_node_ratio,
                    "feature_shift_thresholds": self.config.shift_thresholds,
                },
            },
            "feature_metrics": metrics,
        }

    def _corroborated_drift_nodes(
        self,
        feature: str,
        records: list[JoinedRecord],
    ) -> set[str]:
        by_node: dict[str, list[JoinedRecord]] = defaultdict(list)
        for record in records:
            by_node[record.node_id].append(record)

        affected = set()
        threshold = self.config.shift_thresholds[feature]
        for node_id, node_records in by_node.items():
            if not any(record.drift_detected for record in node_records):
                continue
            shifts = [
                record.observed_value - record.baseline_estimate
                for record in node_records
                if record.baseline_estimate is not None
            ]
            if shifts and abs(statistics.fmean(shifts)) >= threshold:
                affected.add(node_id)
        return affected

    def _feature_metrics(
        self,
        records: list[JoinedRecord],
        drift_nodes: set[str],
    ) -> dict[str, Any]:
        feature_nodes = {record.node_id for record in records}
        if not records or not feature_nodes:
            return {
                "status": "insufficient_data",
                "consensus_ratio": 0.0,
                "mean_shift": None,
                "cross_sectional_stddev": None,
                "average_correlation": None,
            }

        shifts = [
            record.observed_value - record.baseline_estimate
            for record in records
            if record.baseline_estimate is not None
        ]
        return {
            "status": "drift" if drift_nodes else "normal",
            "consensus_ratio": round(len(drift_nodes) / len(feature_nodes), 6),
            "mean_shift": round(statistics.fmean(shifts), 6) if shifts else None,
            "cross_sectional_stddev": _average_cross_sectional_stddev(records),
            "average_correlation": _average_node_correlation(records),
        }

    def _network_classification(
        self,
        availability: float,
        affected_nodes: list[str],
        drift_nodes_by_feature: dict[str, set[str]],
    ) -> tuple[str, float]:
        if availability < self.config.minimum_node_ratio:
            return "insufficient_data", availability
        if not affected_nodes:
            return "normal", availability
        if len(affected_nodes) == 1:
            return "local_drift", availability * (1 - 1 / self.config.expected_nodes)

        affected_ratio = len(affected_nodes) / self.config.expected_nodes
        shared_feature = any(
            len(nodes) / self.config.expected_nodes >= self.config.global_node_ratio
            for nodes in drift_nodes_by_feature.values()
        )
        if affected_ratio >= self.config.global_node_ratio and shared_feature:
            return "global_drift", availability * min(affected_ratio, 1.0)
        return "mixed_drift", availability * max(affected_ratio, 0.5)


def _average_cross_sectional_stddev(records: list[JoinedRecord]) -> float | None:
    values_by_sequence: dict[int, list[float]] = defaultdict(list)
    for record in records:
        values_by_sequence[record.sequence].append(record.observed_value)
    deviations = [
        statistics.pstdev(values)
        for values in values_by_sequence.values()
        if len(values) >= 2
    ]
    return round(statistics.fmean(deviations), 6) if deviations else None


def _average_node_correlation(records: list[JoinedRecord]) -> float | None:
    series: dict[str, dict[int, float]] = defaultdict(dict)
    for record in records:
        series[record.node_id][record.sequence] = record.observed_value

    correlations: list[float] = []
    for left, right in combinations(sorted(series), 2):
        common = sorted(set(series[left]) & set(series[right]))
        if len(common) < 2:
            continue
        left_values = [series[left][sequence] for sequence in common]
        right_values = [series[right][sequence] for sequence in common]
        correlation = _pearson(left_values, right_values)
        if correlation is not None:
            correlations.append(correlation)
    return round(statistics.fmean(correlations), 6) if correlations else None


def _pearson(left: list[float], right: list[float]) -> float | None:
    left_mean = statistics.fmean(left)
    right_mean = statistics.fmean(right)
    left_delta = [value - left_mean for value in left]
    right_delta = [value - right_mean for value in right]
    denominator = math.sqrt(
        sum(value * value for value in left_delta)
        * sum(value * value for value in right_delta)
    )
    if denominator == 0:
        return None
    return max(-1.0, min(1.0, sum(a * b for a, b in zip(left_delta, right_delta)) / denominator))


def _format_utc(value: datetime) -> str:
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )
