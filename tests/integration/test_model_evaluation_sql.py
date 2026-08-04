import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
MIGRATION = ROOT / "infrastructure/timescaledb/002_model_evaluation.sql"


class ModelEvaluationSqlTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.sql = MIGRATION.read_text(encoding="utf-8")

    def test_evaluation_views_are_idempotently_defined(self) -> None:
        for view in (
            "experiment_bounds",
            "ground_truth_intervals",
            "local_ground_truth_targets",
            "local_truth_event_evaluation",
            "local_alert_evaluation",
            "central_window_evaluation",
        ):
            with self.subTest(view=view):
                self.assertIn(f"CREATE OR REPLACE VIEW {view}", self.sql)

    def test_local_matching_uses_documented_event_tolerance(self) -> None:
        self.assertIn("INTERVAL '60 seconds'", self.sql)
        self.assertIn("matched.event_time - target.truth_time", self.sql)
        self.assertIn("'detected'", self.sql)
        self.assertIn("'missed'", self.sql)
        self.assertIn("'false_positive'", self.sql)

    def test_evaluation_lookups_are_indexed_by_experiment_and_time(self) -> None:
        self.assertIn("telemetry_experiment_time_idx", self.sql)
        self.assertIn("ground_truth_experiment_time_idx", self.sql)
        self.assertIn("WHERE sample.experiment_id = target.experiment_id", self.sql)

    def test_central_windows_distinguish_error_types(self) -> None:
        for evaluation in (
            "correct",
            "false_positive",
            "false_negative",
            "wrong_class",
            "insufficient_data",
        ):
            with self.subTest(evaluation=evaluation):
                self.assertIn(f"'{evaluation}'", self.sql)


if __name__ == "__main__":
    unittest.main()
