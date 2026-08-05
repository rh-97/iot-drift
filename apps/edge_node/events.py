from __future__ import annotations

from datetime import datetime, timezone
from typing import Any
from uuid import uuid4

from river import __version__ as river_version

from .config import EdgeConfig
from .detectors import DetectionResult


SCHEMA_VERSION = "1.0.0"
GROUND_TRUTH_SCHEMA_VERSION = "1.1.0"
EDGE_BATCH_SCHEMA_VERSION = "2.0.0"
NEURAL_EDGE_BATCH_SCHEMA_VERSION = "3.0.0"


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def format_utc(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat(timespec="milliseconds").replace(
        "+00:00", "Z"
    )


def telemetry_event(
    config: EdgeConfig,
    event_time: datetime,
    sequence: int,
    features: dict[str, float],
) -> dict[str, Any]:
    return {
        "schema_version": SCHEMA_VERSION,
        "event_type": "telemetry",
        "event_id": str(uuid4()),
        "event_time": format_utc(event_time),
        "experiment_id": config.experiment_id,
        "node_id": config.node_id,
        "sequence": sequence,
        "features": features,
    }


def edge_detection_decision(
    config: EdgeConfig,
    feature: str,
    observed_value: float,
    result: DetectionResult,
    detection_delay_ms: float | None,
) -> dict[str, Any]:
    return {
        "event_id": str(uuid4()),
        "feature": feature,
        "observed_value": observed_value,
        "detector": {
            "name": config.detector_name,
            "version": (
                "numpy-vae-1.0.0"
                if config.detector_name == "vae"
                else f"river-{river_version}"
            ),
            "parameters": detector_parameters(config.detector_name),
        },
        "drift_detected": result.drift_detected,
        "score": result.score,
        "baseline_estimate": round(result.baseline_estimate, 6),
        "detection_delay_ms": detection_delay_ms,
    }


def edge_detection_batch_event(
    config: EdgeConfig,
    event_time: datetime,
    source_event_id: str,
    sequence: int,
    decisions: list[dict[str, Any]],
    neural_context: dict[str, Any] | None = None,
) -> dict[str, Any]:
    event = {
        "schema_version": (
            NEURAL_EDGE_BATCH_SCHEMA_VERSION
            if neural_context is not None
            else EDGE_BATCH_SCHEMA_VERSION
        ),
        "event_type": "edge_detection_batch",
        "event_id": str(uuid4()),
        "event_time": format_utc(event_time),
        "experiment_id": config.experiment_id,
        "node_id": config.node_id,
        "source_event_id": source_event_id,
        "sequence": sequence,
        "decisions": decisions,
    }
    if neural_context is not None:
        event["neural_context"] = neural_context
    return event


def ground_truth_event(
    config: EdgeConfig,
    event_time: datetime,
    affected_nodes: list[str],
    magnitude: dict[str, float],
) -> dict[str, Any]:
    return {
        "schema_version": GROUND_TRUTH_SCHEMA_VERSION,
        "event_type": "ground_truth",
        "event_id": str(uuid4()),
        "event_time": format_utc(event_time),
        "experiment_id": config.experiment_id,
        "scope": config.scenario,
        "shape": config.drift_shape,
        "drift_kind": config.drift_kind,
        "affected_nodes": affected_nodes,
        "affected_features": list(config.drift_features),
        "direction": config.drift_direction,
        "magnitude": magnitude,
    }


def detector_parameters(name: str) -> dict[str, float | int]:
    if name == "adwin":
        return {"delta": 0.05}
    if name == "page_hinkley":
        return {
            "min_instances": 30,
            "delta": 0.005,
            "threshold": 50.0,
            "alpha": 0.9999,
        }
    if name == "kswin":
        return {"alpha": 0.005, "window_size": 100, "stat_size": 30}
    return {"windowed_multivariate": 1}
