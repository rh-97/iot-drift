import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]


class DriftKindMigrationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.sql = (
            ROOT / "infrastructure/timescaledb/004_drift_kinds.sql"
        ).read_text(encoding="utf-8")

    def test_drift_kind_storage_is_idempotent_and_constrained(self) -> None:
        self.assertIn("ADD COLUMN IF NOT EXISTS drift_kind", self.sql)
        self.assertIn("experiment_ground_truth_drift_kind_check", self.sql)
        self.assertIn("ground_truth_kind_lookup_idx", self.sql)


if __name__ == "__main__":
    unittest.main()
