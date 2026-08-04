import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class NeuralMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.sql = (ROOT / "infrastructure/timescaledb/003_neural_context.sql").read_text(
            encoding="utf-8"
        )

    def test_neural_context_storage_is_idempotent_and_indexed(self):
        self.assertIn("CREATE TABLE IF NOT EXISTS edge_neural_contexts", self.sql)
        self.assertIn("create_hypertable", self.sql)
        self.assertIn("edge_neural_context_lookup_idx", self.sql)
        self.assertIn("CREATE OR REPLACE VIEW edge_neural_scores", self.sql)


if __name__ == "__main__":
    unittest.main()
