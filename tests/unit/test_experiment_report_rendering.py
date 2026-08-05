import importlib.util
import tempfile
import unittest
from pathlib import Path

from scripts.generate_experiment_report import performance_figure, timeline_figure


MATPLOTLIB_AVAILABLE = importlib.util.find_spec("matplotlib") is not None


@unittest.skipUnless(MATPLOTLIB_AVAILABLE, "matplotlib is required for report rendering")
class ExperimentReportRenderingTests(unittest.TestCase):
    def test_performance_and_timeline_figures_render_png_and_pdf(self) -> None:
        rows = []
        for edge, central, f1 in (("adwin", "rules", 0.5), ("vae", "attention", 0.8)):
            rows.append(
                {
                    "scenario": "global",
                    "drift_kind": "correlation",
                    "drift_shape": "gradual",
                    "edge_model": edge,
                    "central_model": central,
                    "central_drift_f1": f1,
                    "edge_false_positive_rate": 0.1,
                    "central_delay_ms": 1000,
                }
            )
        timeline = {
            "configuration": {
                "seed": 33003,
                "drift_kind": "correlation",
            },
            "timeline": {
                "telemetry": [
                    {
                        "time": f"2026-08-05T00:00:0{second}Z",
                        "node_id": "node_1",
                        "temperature_c": 20 + second,
                        "vibration_rms": 0.3 + second / 100,
                        "humidity_pct": 50 - second,
                    }
                    for second in range(6)
                ],
                "edge_neural": [
                    {
                        "time": f"2026-08-05T00:00:0{second}Z",
                        "node_id": "node_1",
                        "reconstruction_error": second / 10,
                        "threshold": 0.3,
                    }
                    for second in range(1, 6)
                ],
                "edge_alerts": [
                    {
                        "time": "2026-08-05T00:00:04Z",
                        "node_id": "node_1",
                        "feature": "temperature_c",
                        "alert_count": 1,
                    }
                ],
                "central": [
                    {
                        "window_end": "2026-08-05T00:00:03Z",
                        "classification": "normal",
                        "global_score": "0.2",
                        "threshold": "0.4",
                    },
                    {
                        "window_end": "2026-08-05T00:00:05Z",
                        "classification": "global_drift",
                        "global_score": "0.8",
                        "threshold": "0.4",
                    },
                ],
                "ground_truth": [
                    {"event_time": "2026-08-05T00:00:03Z"}
                ],
            },
        }
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            performance_paths = performance_figure(rows, output)
            timeline_paths = timeline_figure(timeline, output)

            for path in performance_paths + timeline_paths:
                self.assertTrue(Path(path).is_file())
                self.assertGreater(Path(path).stat().st_size, 100)


if __name__ == "__main__":
    unittest.main()
