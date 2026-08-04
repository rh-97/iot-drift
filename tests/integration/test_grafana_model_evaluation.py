import json
import unittest
from pathlib import Path


ROOT = Path(__file__).resolve().parents[2]
EVALUATION_PATH = (
    ROOT / "infrastructure/grafana/dashboards/iot-drift-model-evaluation.json"
)
OVERVIEW_PATH = ROOT / "infrastructure/grafana/dashboards/iot-drift-overview.json"


class GrafanaModelEvaluationTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dashboard = json.loads(EVALUATION_PATH.read_text(encoding="utf-8"))
        cls.overview = json.loads(OVERVIEW_PATH.read_text(encoding="utf-8"))

    def panel(self, title: str) -> dict:
        return next(panel for panel in self.dashboard["panels"] if panel["title"] == title)

    def test_dashboard_is_focused_and_defaults_to_thirty_minutes(self) -> None:
        self.assertEqual(self.dashboard["uid"], "iot-drift-model-evaluation")
        self.assertEqual(self.dashboard["title"], "Baseline Drift Model Evaluation")
        self.assertEqual(self.dashboard["time"], {"from": "now-30m", "to": "now"})
        self.assertEqual(self.dashboard["refresh"], "10s")
        self.assertLessEqual(len(self.dashboard["panels"]), 11)
        self.assertNotIn(
            "Recent Local Classifications",
            {panel["title"] for panel in self.dashboard["panels"]},
        )

    def test_headline_metrics_cover_local_and_central_errors(self) -> None:
        titles = {panel["title"] for panel in self.dashboard["panels"]}
        self.assertTrue(
            {
                "Local Event Recall",
                "Local False Alerts / Hour",
                "Central Macro F1",
                "Central Misclassification Rate",
            }.issubset(titles)
        )
        self.assertIn("60 seconds", self.panel("Local Event Recall")["description"])
        self.assertIn(
            "central_window_evaluation",
            self.panel("Central Macro F1")["targets"][0]["rawSql"],
        )

    def test_feature_graphs_overlay_local_outcomes(self) -> None:
        titles = {
            "Temperature · Stream and Local Outcomes",
            "Vibration · Stream and Local Outcomes",
            "Humidity · Stream and Local Outcomes",
        }
        for title in titles:
            panel = self.panel(title)
            queries = " ".join(target["rawSql"] for target in panel["targets"])
            with self.subTest(panel=title):
                self.assertEqual(panel["type"], "timeseries")
                self.assertEqual(len(panel["targets"]), 3)
                self.assertIn("telemetry_1s", queries)
                self.assertIn("local_alert_evaluation", queries)
                self.assertIn("local_truth_event_evaluation", queries)
                self.assertIn("false negative", queries)

    def test_ground_truth_and_central_mismatches_have_aligned_timeline(self) -> None:
        annotation = self.dashboard["annotations"]["list"][0]
        self.assertIn("ground_truth_intervals", annotation["rawQuery"])
        self.assertIn("truth_end AS timeend", annotation["rawQuery"])
        timeline = self.panel("Central Classification · Ground Truth vs Prediction")
        self.assertEqual(timeline["type"], "state-timeline")
        query = timeline["targets"][0]["rawSql"]
        self.assertIn("expected_classification", query)
        self.assertIn("Central prediction", query)
        self.assertIn("false_positive", query)
        self.assertIn("false_negative", query)

    def test_compact_detail_panels_show_feature_metrics_and_confusion(self) -> None:
        local = self.panel("Local Event Performance by Feature")
        central = self.panel("Central Confusion Matrix")
        self.assertEqual(local["type"], "table")
        self.assertIn("Median delay", local["targets"][0]["rawSql"])
        self.assertEqual(central["type"], "table")
        self.assertIn("Expected \\ Predicted", central["targets"][0]["rawSql"])

    def test_dashboards_link_to_each_other(self) -> None:
        self.assertEqual(self.dashboard["links"][0]["url"], "/d/iot-drift-overview")
        self.assertEqual(
            self.overview["links"][0]["url"],
            "/d/iot-drift-model-evaluation",
        )

    def test_every_panel_uses_the_provisioned_database(self) -> None:
        for panel in self.dashboard["panels"]:
            with self.subTest(panel=panel["title"]):
                self.assertEqual(
                    panel["datasource"]["uid"],
                    "iot-drift-timescaledb",
                )


if __name__ == "__main__":
    unittest.main()
