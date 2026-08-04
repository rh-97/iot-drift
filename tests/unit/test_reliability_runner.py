import unittest
from datetime import datetime, timezone

from scripts.validate_pipeline import event_pair, parse_consumer_group_lag


class ReliabilityRunnerTests(unittest.TestCase):
    def test_consumer_group_lag_is_summed_across_topics(self) -> None:
        output = """
GROUP TOPIC PARTITION CURRENT-OFFSET LOG-END-OFFSET LAG CONSUMER-ID
iot-storage-writer-v1 sensor.telemetry 0 100 103 3 consumer-a
iot-storage-writer-v1 drift.edge.v2 0 200 205 5 consumer-a
"""

        result = parse_consumer_group_lag(output)

        self.assertEqual(result["total_lag"], 8)
        self.assertEqual(len(result["partitions"]), 2)

    def test_late_probe_pair_links_all_three_features(self) -> None:
        telemetry, edge_batch = event_pair(
            "validation-probe", datetime(2026, 8, 1, tzinfo=timezone.utc)
        )

        self.assertEqual(len(edge_batch["decisions"]), 3)
        self.assertEqual(
            {edge["feature"] for edge in edge_batch["decisions"]},
            {"temperature_c", "vibration_rms", "humidity_pct"},
        )
        self.assertTrue(
            edge_batch["source_event_id"] == telemetry["event_id"]
        )


if __name__ == "__main__":
    unittest.main()
