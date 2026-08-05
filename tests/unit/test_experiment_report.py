import unittest

from scripts.generate_experiment_report import condition_label, markdown_table


class ExperimentReportTests(unittest.TestCase):
    def test_condition_label_names_kind_scope_and_shape(self) -> None:
        self.assertEqual(
            condition_label(
                {
                    "scenario": "global",
                    "drift_kind": "correlation",
                    "drift_shape": "gradual",
                }
            ),
            "correlation-global-gradual",
        )
        self.assertEqual(
            condition_label(
                {"scenario": "none", "drift_kind": "mean", "drift_shape": "step"}
            ),
            "none",
        )

    def test_markdown_table_is_report_ready(self) -> None:
        output = markdown_table(
            [{"model": "Baseline", "f1": 0.75}], ["model", "f1"]
        )

        self.assertIn("| Model | F1 |", output)
        self.assertIn("| Baseline | 0.75 |", output)


if __name__ == "__main__":
    unittest.main()
