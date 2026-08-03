import json
import unittest
from pathlib import Path

import yaml


ROOT = Path(__file__).resolve().parents[2]
DASHBOARD_PATH = (
    ROOT / "infrastructure/grafana/dashboards/iot-drift-overview.json"
)
DATASOURCE_PATH = (
    ROOT / "infrastructure/grafana/provisioning/datasources/timescaledb.yaml"
)


class GrafanaProvisioningTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.dashboard = json.loads(DASHBOARD_PATH.read_text())
        cls.datasource = yaml.safe_load(DATASOURCE_PATH.read_text())["datasources"][0]

    def test_timescaledb_datasource_is_stable_and_read_only(self) -> None:
        self.assertEqual(self.datasource["uid"], "iot-drift-timescaledb")
        self.assertEqual(self.datasource["type"], "postgres")
        self.assertEqual(self.datasource["url"], "timescaledb:5432")
        self.assertTrue(self.datasource["jsonData"]["timescaledb"])
        self.assertFalse(self.datasource["editable"])

    def test_dashboard_covers_the_pipeline(self) -> None:
        self.assertEqual(self.dashboard["uid"], "iot-drift-overview")
        titles = {panel["title"] for panel in self.dashboard["panels"]}
        self.assertEqual(
            titles,
            {
                "Current Central Classification",
                "Decision Confidence",
                "Local Drift Alerts",
                "Rejected Events",
                "Temperature by Edge Node",
                "Vibration RMS by Node",
                "Humidity by Edge Node",
                "Recent Local Classifications",
                "Recent Central Decisions",
                "Experiment Ground Truth",
            },
        )

    def test_local_classification_table_exposes_edge_decisions(self) -> None:
        panel = next(
            item
            for item in self.dashboard["panels"]
            if item["title"] == "Recent Local Classifications"
        )
        query = panel["targets"][0]["rawSql"]
        self.assertIn("edge_detections", query)
        self.assertIn("drift_detected", query)
        self.assertIn("node_id IN (${node:sqlstring})", query)
        self.assertIn('AS "Classification"', query)

    def test_current_classification_maps_central_contract_values(self) -> None:
        panel = next(
            item
            for item in self.dashboard["panels"]
            if item["title"] == "Current Central Classification"
        )
        query = panel["targets"][0]["rawSql"]
        for classification in (
            "normal",
            "local_drift",
            "mixed_drift",
            "global_drift",
            "insufficient_data",
        ):
            with self.subTest(classification=classification):
                self.assertIn(f"WHEN '{classification}'", query)
        self.assertIn("ELSE NULL", query)

    def test_every_query_uses_the_provisioned_datasource(self) -> None:
        for panel in self.dashboard["panels"]:
            with self.subTest(panel=panel["title"]):
                self.assertEqual(
                    panel["datasource"]["uid"], "iot-drift-timescaledb"
                )
                self.assertTrue(panel["targets"][0]["rawQuery"])

    def test_filters_and_ground_truth_annotation_are_present(self) -> None:
        variables = {item["name"] for item in self.dashboard["templating"]["list"]}
        self.assertEqual(variables, {"experiment", "node"})
        annotations = self.dashboard["annotations"]["list"]
        self.assertEqual(len(annotations), 1)
        self.assertIn("experiment_ground_truth", annotations[0]["rawQuery"])

    def test_sensor_panels_preserve_short_term_variability(self) -> None:
        sensor_titles = {
            "Temperature by Edge Node",
            "Vibration RMS by Node",
            "Humidity by Edge Node",
        }
        for panel in self.dashboard["panels"]:
            if panel["title"] not in sensor_titles:
                continue
            with self.subTest(panel=panel["title"]):
                self.assertIn("telemetry_1s", panel["targets"][0]["rawSql"])
                self.assertEqual(
                    panel["fieldConfig"]["defaults"]["custom"]["lineInterpolation"],
                    "linear",
                )


if __name__ == "__main__":
    unittest.main()
