import unittest

from scripts.benchmark_detector import benchmark


class DetectorBenchmarkTests(unittest.TestCase):
    def test_benchmark_reports_outcomes_without_accuracy_gate(self) -> None:
        report = benchmark(
            trials=1,
            duration_seconds=40,
            drift_start_seconds=20,
            sample_rate_hz=2,
        )

        self.assertEqual(report["window_count"], 16)
        self.assertGreaterEqual(report["accuracy"], 0.0)
        self.assertLessEqual(report["accuracy"], 1.0)
        self.assertIn("normal_false_alarm_rate", report)
        self.assertEqual(
            {trial["scenario"] for trial in report["trials"]},
            {"none", "local", "global", "mixed"},
        )


if __name__ == "__main__":
    unittest.main()
