import unittest

from apps.storage_writer.records import database_record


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

    def test_unknown_event_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "unsupported event_type"):
            database_record({"event_type": "mystery"}, wrapped)


if __name__ == "__main__":
    unittest.main()
