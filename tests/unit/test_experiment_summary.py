import json
import tempfile
import unittest
from pathlib import Path

from scripts.summarize_experiments import (
    confusion_rows,
    grouped_summary,
    load_results,
    paired_deltas,
    result_row,
)


def result(experiment_id: str, edge: str, central: str, accuracy: float) -> dict:
    return {
        "schema_version": "1.0.0",
        "experiment_id": experiment_id,
        "status": "completed",
        "configuration": {
            "seed": 11,
            "matrix": "core",
            "case_name": "baseline-global" if edge == "adwin" else "proposed-global",
            "scenario": "global",
            "edge_model": edge,
            "central_model": central,
        },
        "metrics": {
            "edge_detection": {
                "true_positive": 8,
                "false_positive": 2,
                "false_negative": 2,
                "true_negative": 8,
                "f1": 0.8,
                "false_positive_rate": 0.2,
            },
            "central_detection": {
                "classification_accuracy": accuracy,
                "correct_detection_delay_ms": 1000,
                "drift_binary": {
                    "true_positive": 4,
                    "false_positive": 1,
                    "false_negative": 1,
                    "true_negative": 4,
                    "f1": 0.8,
                },
            },
            "telemetry": {
                "throughput_events_per_second": 40,
                "ingest_freshness_p95_ms": 200,
            },
        },
    }


class ExperimentSummaryTests(unittest.TestCase):
    def test_paired_delta_is_proposed_minus_baseline(self) -> None:
        rows = [
            result_row(result("baseline", "adwin", "rules", 0.6)),
            result_row(result("proposed", "vae", "attention", 0.8)),
        ]

        deltas = paired_deltas(rows)

        self.assertEqual(len(deltas), 1)
        self.assertAlmostEqual(deltas[0]["delta_central_accuracy"], 0.2)
        self.assertEqual(len(grouped_summary(rows)), 2)

    def test_confusion_export_contains_edge_and_central_rows(self) -> None:
        rows = confusion_rows([result("proposed", "vae", "attention", 0.8)])

        self.assertEqual({row["level"] for row in rows}, {"edge", "central"})
        self.assertEqual(rows[0]["true_positive"], 8)

    def test_loader_ignores_failed_results(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            runs = Path(directory) / "matrix/runs"
            runs.mkdir(parents=True)
            good = result("good", "adwin", "rules", 0.5)
            failed = {**good, "experiment_id": "failed", "status": "failed"}
            (runs / "good.json").write_text(json.dumps(good), encoding="utf-8")
            (runs / "failed.json").write_text(json.dumps(failed), encoding="utf-8")

            loaded = load_results(Path(directory))

        self.assertEqual([item["experiment_id"] for item in loaded], ["good"])


if __name__ == "__main__":
    unittest.main()
