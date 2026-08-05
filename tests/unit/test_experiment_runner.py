import json
import tempfile
import unittest
from pathlib import Path

from scripts.run_experiments import (
    ExperimentCase,
    Pipeline,
    ResourceSampler,
    binary_scores,
    collect_timeline,
    completed_result_for,
    load_matrix,
    parse_memory_mib,
    retry_case,
    select_cases,
)


ROOT = Path(__file__).resolve().parents[2]


class ExperimentRunnerTests(unittest.TestCase):
    @staticmethod
    def attention_case() -> ExperimentCase:
        return ExperimentCase.create(
            "test",
            {
                "name": "attention",
                "edge_model": "vae",
                "central_model": "attention",
                "scenario": "global",
            },
            {
                "sample_rate_hz": 2,
                "measurement_seconds": 30,
                "drain_seconds": 60,
                "drift_start_seconds": 18,
                "drift_features": ["temperature_c"],
            },
            3,
        )

    def test_all_matrices_expand_to_unique_deterministic_runs(self) -> None:
        expected = {"smoke.json": 8, "core.json": 90, "ablations.json": 15}
        for name, count in expected.items():
            with self.subTest(matrix=name):
                _, first = load_matrix(ROOT / "config/experiments" / name)
                _, second = load_matrix(ROOT / "config/experiments" / name)
                self.assertEqual(len(first), count)
                self.assertEqual(
                    [case.experiment_id for case in first],
                    [case.experiment_id for case in second],
                )
                self.assertEqual(len({case.experiment_id for case in first}), count)

    def test_paired_cases_derive_identical_node_seeds(self) -> None:
        _, cases = load_matrix(ROOT / "config/experiments/core.json")
        baseline = next(
            case
            for case in cases
            if case.name == "baseline-correlation-global-gradual" and case.seed == 11003
        )
        proposed = next(
            case
            for case in cases
            if case.name == "proposed-correlation-global-gradual" and case.seed == 11003
        )

        self.assertEqual(
            baseline.configuration["node_seeds"], proposed.configuration["node_seeds"]
        )
        self.assertEqual(baseline.configuration["drift_kind"], "correlation")
        self.assertEqual(len(set(baseline.configuration["node_seeds"].values())), 4)

    def test_case_hash_changes_when_configuration_changes(self) -> None:
        defaults = {
            "sample_rate_hz": 10,
            "measurement_seconds": 120,
            "drain_seconds": 25,
            "drift_start_seconds": 60,
            "drift_features": ["temperature_c"],
        }
        first = ExperimentCase.create(
            "test",
            {"name": "case", "edge_model": "adwin", "central_model": "rules", "scenario": "global"},
            defaults,
            7,
        )
        second = ExperimentCase.create(
            "test",
            {"name": "case", "edge_model": "vae", "central_model": "attention", "scenario": "global"},
            defaults,
            7,
        )

        self.assertNotEqual(first.config_hash, second.config_hash)
        self.assertNotEqual(first.experiment_id, second.experiment_id)

    def test_filters_and_maximum_are_applied_after_expansion(self) -> None:
        _, cases = load_matrix(ROOT / "config/experiments/core.json")
        selected = select_cases(cases, ["proposed-correlation-global-gradual"], 2)

        self.assertEqual(len(selected), 2)
        self.assertTrue(
            all(case.name == "proposed-correlation-global-gradual" for case in selected)
        )

    def test_memory_and_binary_metric_helpers(self) -> None:
        self.assertEqual(parse_memory_mib("1GiB"), 1024)
        self.assertAlmostEqual(parse_memory_mib("512MiB"), 512)
        scores = binary_scores(tp=8, fp=2, fn=2, tn=8)
        self.assertEqual(scores["precision"], 0.8)
        self.assertEqual(scores["recall"], 0.8)
        self.assertEqual(scores["f1"], 0.8)

    def test_result_contract_accepts_minimal_result(self) -> None:
        schema = json.loads(
            (ROOT / "contracts/experiment-result.schema.json").read_text(encoding="utf-8")
        )
        self.assertEqual(schema["$schema"], "https://json-schema.org/draft/2020-12/schema")
        self.assertEqual(schema["properties"]["schema_version"]["const"], "1.0.0")
        self.assertEqual(
            set(schema["required"]),
            {"schema_version", "experiment_id", "status", "configuration", "metrics", "provenance"},
        )

    def test_runner_has_no_destructive_volume_operation(self) -> None:
        source = (ROOT / "scripts/run_experiments.py").read_text(encoding="utf-8")
        self.assertNotIn('compose("down"', source)
        self.assertNotIn("docker volume rm", source)
        self.assertNotIn("TRUNCATE ", source)

    def test_timeline_export_is_portable_json(self) -> None:
        central_row = {
            "model_name": "temporal_node_attention",
            "global_score": "0.125",
            "threshold": "0.100",
            "attention_weights": {"node_1": 0.25},
        }

        class ExportPipeline:
            def sql(self, query):
                self.last_query = query
                if "FROM central_detections" in query:
                    return json.dumps([central_row])
                return "[]"

        case = ExperimentCase.create(
            "test",
            {
                "name": "timeline",
                "edge_model": "vae",
                "central_model": "attention",
                "scenario": "none",
            },
            {
                "sample_rate_hz": 10,
                "measurement_seconds": 20,
                "drain_seconds": 5,
                "drift_start_seconds": 10,
                "drift_features": ["temperature_c"],
            },
            3,
        )

        timeline = collect_timeline(ExportPipeline(), case)

        self.assertEqual(timeline["resolution_seconds"], 1)
        self.assertEqual(
            set(timeline),
            {"resolution_seconds", "telemetry", "edge_neural", "edge_alerts", "central", "ground_truth"},
        )
        self.assertEqual(timeline["central"], [central_row])

    def test_starting_edges_preserves_explicit_attention_container(self) -> None:
        class RecordingPipeline(Pipeline):
            def __init__(self):
                super().__init__(verbose=False)
                self.calls = []

            def compose(self, *args, overrides=None, check=True):
                self.calls.append((args, overrides))
                return ""

            def healthy(self, container):
                return True

        pipeline = RecordingPipeline()
        case = self.attention_case()

        pipeline.start_central(case)
        pipeline.start_edges(case)

        central_args, central_environment = pipeline.calls[0]
        edge_args, _ = pipeline.calls[1]
        self.assertEqual(central_environment["CENTRAL_MODEL"], "attention")
        self.assertIn("--force-recreate", central_args)
        self.assertIn("--no-deps", edge_args)
        self.assertNotIn("central-processor", edge_args)

    def test_resource_summary_includes_whole_system_totals(self) -> None:
        sampler = ResourceSampler(None)
        sampler.samples = [
            {"at": "one", "container": "edge", "cpu_percent": 10.0, "memory_mib": 20.0},
            {"at": "one", "container": "central", "cpu_percent": 30.0, "memory_mib": 40.0},
        ]

        result = sampler.finish()

        self.assertEqual(result["system"]["cpu_peak_percent"], 40.0)
        self.assertEqual(result["system"]["memory_peak_mib"], 60.0)

    def test_resume_uses_completed_retry_or_creates_fresh_attempt(self) -> None:
        _, cases = load_matrix(ROOT / "config/experiments/smoke.json")
        case = cases[0]
        with tempfile.TemporaryDirectory() as directory:
            runs = Path(directory)
            retry = retry_case(case, runs)
            self.assertEqual(retry.experiment_id, f"{case.experiment_id}-r2")
            result_path = runs / f"{retry.experiment_id}.json"
            result_path.write_text(
                json.dumps(
                    {
                        "experiment_id": retry.experiment_id,
                        "status": "completed",
                        "provenance": {"configuration_sha256": case.config_hash},
                    }
                ),
                encoding="utf-8",
            )

            completed = completed_result_for(runs, case.config_hash)

        self.assertIsNotNone(completed)
        self.assertEqual(completed[1]["experiment_id"], retry.experiment_id)


if __name__ == "__main__":
    unittest.main()
