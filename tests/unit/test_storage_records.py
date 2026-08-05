import unittest

from apps.storage_writer.records import database_record, database_records


def wrapped(value):
    return ("json", value)


class StorageRecordTests(unittest.TestCase):
    def test_telemetry_is_flattened_for_querying(self):
        record = database_record(
            {
                "event_type": "telemetry",
                "event_time": "2026-08-01T00:00:00Z",
                "event_id": "id",
                "experiment_id": "exp",
                "node_id": "node_1",
                "sequence": 7,
                "features": {
                    "temperature_c": 22.5,
                    "vibration_rms": 0.4,
                    "humidity_pct": 48.0,
                },
            },
            wrapped,
        )
        self.assertIn("INSERT INTO telemetry", record.statement)
        self.assertEqual(record.parameters[-3:], (22.5, 0.4, 48.0))

    def test_central_nested_metrics_remain_json(self):
        record = database_record(
            {
                "event_type": "central_detection",
                "event_id": "id",
                "event_time": "now",
                "experiment_id": "exp",
                "window_start": "start",
                "window_end": "end",
                "classification": "normal",
                "confidence": 1.0,
                "expected_nodes": 4,
                "observed_nodes": 4,
                "input_event_count": 40,
                "affected_nodes": [],
                "affected_features": [],
                "model": {"name": "consensus"},
                "feature_metrics": {"temperature_c": {"status": "normal"}},
            },
            wrapped,
        )
        self.assertEqual(record.parameters[-2], ("json", {"name": "consensus"}))
        self.assertEqual(
            record.parameters[-1],
            ("json", {"temperature_c": {"status": "normal"}}),
        )

    def test_ground_truth_preserves_drift_kind(self):
        record = database_record(
            {
                "event_type": "ground_truth",
                "event_id": "id",
                "event_time": "now",
                "experiment_id": "exp",
                "scope": "global",
                "shape": "step",
                "drift_kind": "correlation",
                "affected_nodes": ["node_1"],
                "affected_features": ["temperature_c", "vibration_rms"],
                "direction": "increase",
                "magnitude": {"temperature_c": 0.85, "vibration_rms": 0.85},
            },
            wrapped,
        )

        self.assertIn("drift_kind", record.statement)
        self.assertEqual(record.parameters[5], "correlation")

    def test_edge_batch_expands_to_three_database_rows(self):
        event = {
            "event_type": "edge_detection_batch",
            "event_time": "2026-08-01T00:00:00Z",
            "experiment_id": "exp",
            "node_id": "node_1",
            "source_event_id": "source",
            "sequence": 7,
            "decisions": [],
        }
        for feature in ("temperature_c", "vibration_rms", "humidity_pct"):
            event["decisions"].append(
                {
                    "event_id": feature,
                    "feature": feature,
                    "observed_value": 1.0,
                    "detector": {"name": "adwin"},
                    "drift_detected": False,
                    "score": 0.0,
                    "baseline_estimate": 1.0,
                    "detection_delay_ms": None,
                }
            )

        records = database_records(event, wrapped)

        self.assertEqual(len(records), 3)
        self.assertTrue(all("INSERT INTO edge_detections" in r.statement for r in records))

    def test_neural_batch_adds_one_context_record(self):
        event = {
            "schema_version": "3.0.0",
            "event_type": "edge_detection_batch",
            "event_id": "batch",
            "event_time": "2026-08-04T00:00:00Z",
            "experiment_id": "exp",
            "node_id": "node_1",
            "source_event_id": "source",
            "sequence": 9,
            "decisions": [],
            "neural_context": {
                "ready": True,
                "training_state": "adaptive",
                "window_size": 16,
                "latent_mean": [0.1, 0.2],
                "reconstruction_error": 0.3,
                "feature_reconstruction_errors": {"temperature_c": 0.3},
                "threshold": 0.5,
                "feature_thresholds": {"temperature_c": 0.5},
                "model": {"name": "tiny_vae"},
            },
        }

        records = database_records(event, wrapped)

        self.assertEqual(len(records), 1)
        self.assertIn("INSERT INTO edge_neural_contexts", records[0].statement)

    def test_unknown_event_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "unsupported event_type"):
            database_record({"event_type": "mystery"}, wrapped)


if __name__ == "__main__":
    unittest.main()
