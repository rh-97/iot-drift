import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class CentralStreamDesignTests(unittest.TestCase):
    def test_central_stream_consumes_only_batched_edge_decisions(self) -> None:
        source = (ROOT / "apps/central_processor/stream.py").read_text()

        self.assertIn('.option("subscribe", config.edge_drift_topic)', source)
        self.assertIn("edge_detection_batch_schema", source)
        self.assertNotIn("telemetry_schema", source)
        self.assertNotIn(".join(", source)

    def test_local_spark_parallelism_and_v2_checkpoints_are_bounded(self) -> None:
        source = (ROOT / "apps/central_processor/stream.py").read_text()

        self.assertIn('.master("local[2]")', source)
        self.assertIn("/central-v2", source)
        self.assertIn("/dlq-v2", source)


if __name__ == "__main__":
    unittest.main()
