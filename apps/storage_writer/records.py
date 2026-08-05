from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class DatabaseRecord:
    statement: str
    parameters: tuple[Any, ...]


TELEMETRY_SQL = """
INSERT INTO telemetry (
    event_time, event_id, experiment_id, node_id, sequence,
    temperature_c, vibration_rms, humidity_pct
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_time, event_id) DO NOTHING
"""

EDGE_SQL = """
INSERT INTO edge_detections (
    event_time, event_id, experiment_id, node_id, source_event_id, sequence,
    feature, observed_value, detector, drift_detected, score,
    baseline_estimate, detection_delay_ms
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_time, event_id) DO NOTHING
"""

EDGE_NEURAL_CONTEXT_SQL = """
INSERT INTO edge_neural_contexts (
    event_time, event_id, experiment_id, node_id, source_event_id, sequence,
    ready, training_state, window_size, latent_mean, reconstruction_error,
    feature_reconstruction_errors, threshold, feature_thresholds, model
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_time, event_id) DO NOTHING
"""

CENTRAL_SQL = """
INSERT INTO central_detections (
    event_id, event_time, experiment_id, window_start, window_end,
    classification, confidence, expected_nodes, observed_nodes,
    input_event_count, affected_nodes, affected_features, model, feature_metrics
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""

GROUND_TRUTH_SQL = """
INSERT INTO experiment_ground_truth (
    event_id, event_time, experiment_id, scope, shape, drift_kind, affected_nodes,
    affected_features, direction, magnitude
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""

DLQ_SQL = """
INSERT INTO dead_letters (
    event_id, event_time, original_topic, original_partition, original_offset,
    failure_stage, error_type, error_message, original_payload
) VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s)
ON CONFLICT (event_id) DO NOTHING
"""


def database_record(event: dict[str, Any], json_adapter: Any) -> DatabaseRecord:
    event_type = event.get("event_type")
    if event_type == "telemetry":
        features = event["features"]
        return DatabaseRecord(
            TELEMETRY_SQL,
            (
                event["event_time"], event["event_id"], event["experiment_id"],
                event["node_id"], event["sequence"], features["temperature_c"],
                features["vibration_rms"], features["humidity_pct"],
            ),
        )
    if event_type == "edge_detection":
        return DatabaseRecord(
            EDGE_SQL,
            (
                event["event_time"], event["event_id"], event["experiment_id"],
                event["node_id"], event["source_event_id"], event["sequence"],
                event["feature"], event["observed_value"], json_adapter(event["detector"]),
                event["drift_detected"], event["score"], event["baseline_estimate"],
                event["detection_delay_ms"],
            ),
        )
    if event_type == "central_detection":
        return DatabaseRecord(
            CENTRAL_SQL,
            (
                event["event_id"], event["event_time"], event["experiment_id"],
                event["window_start"], event["window_end"], event["classification"],
                event["confidence"], event["expected_nodes"], event["observed_nodes"],
                event["input_event_count"], event["affected_nodes"],
                event["affected_features"], json_adapter(event["model"]),
                json_adapter(event["feature_metrics"]),
            ),
        )
    if event_type == "ground_truth":
        return DatabaseRecord(
            GROUND_TRUTH_SQL,
            (
                event["event_id"], event["event_time"], event["experiment_id"],
                event["scope"], event["shape"], event.get("drift_kind", "mean"),
                event["affected_nodes"],
                event["affected_features"], event["direction"],
                json_adapter(event["magnitude"]),
            ),
        )
    if event_type == "dead_letter":
        return DatabaseRecord(
            DLQ_SQL,
            (
                event["event_id"], event["event_time"], event["original_topic"],
                event.get("original_partition"), event.get("original_offset"),
                event["failure_stage"], event["error_type"], event["error_message"],
                json_adapter(event["original_payload"]),
            ),
        )
    raise ValueError(f"unsupported event_type: {event_type!r}")


def database_records(
    event: dict[str, Any], json_adapter: Any
) -> list[DatabaseRecord]:
    if event.get("event_type") != "edge_detection_batch":
        return [database_record(event, json_adapter)]

    records = []
    for decision in event["decisions"]:
        records.append(
            DatabaseRecord(
                EDGE_SQL,
                (
                    event["event_time"],
                    decision["event_id"],
                    event["experiment_id"],
                    event["node_id"],
                    event["source_event_id"],
                    event["sequence"],
                    decision["feature"],
                    decision["observed_value"],
                    json_adapter(decision["detector"]),
                    decision["drift_detected"],
                    decision["score"],
                    decision["baseline_estimate"],
                    decision["detection_delay_ms"],
                ),
            )
        )
    if event.get("schema_version") == "3.0.0":
        context = event["neural_context"]
        records.append(
            DatabaseRecord(
                EDGE_NEURAL_CONTEXT_SQL,
                (
                    event["event_time"],
                    event["event_id"],
                    event["experiment_id"],
                    event["node_id"],
                    event["source_event_id"],
                    event["sequence"],
                    context["ready"],
                    context["training_state"],
                    context["window_size"],
                    context["latent_mean"],
                    context["reconstruction_error"],
                    json_adapter(context["feature_reconstruction_errors"]),
                    context["threshold"],
                    json_adapter(context["feature_thresholds"]),
                    json_adapter(context["model"]),
                ),
            )
        )
    return records
