import copy
import json
import unittest
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker, ValidationError


ROOT = Path(__file__).resolve().parents[2]
CONTRACTS = ROOT / "contracts"
EXAMPLES = CONTRACTS / "examples"

CONTRACT_EXAMPLE_PAIRS = {
    "telemetry.schema.json": "telemetry.json",
    "edge-detection.schema.json": "edge-detection.json",
    "edge-neural-detection.schema.json": "edge-neural-detection.json",
    "central-detection.schema.json": "central-detection.json",
    "dead-letter.schema.json": "dead-letter.json",
    "ground-truth.schema.json": "ground-truth.json",
}


def load_json(path: Path) -> dict:
    with path.open(encoding="utf-8") as handle:
        return json.load(handle)


def validator_for(schema_name: str) -> Draft202012Validator:
    schema = load_json(CONTRACTS / schema_name)
    Draft202012Validator.check_schema(schema)
    return Draft202012Validator(schema, format_checker=FormatChecker())


class EventContractTests(unittest.TestCase):
    def test_every_schema_is_valid_and_accepts_its_example(self) -> None:
        for schema_name, example_name in CONTRACT_EXAMPLE_PAIRS.items():
            with self.subTest(schema=schema_name):
                validator_for(schema_name).validate(load_json(EXAMPLES / example_name))

    def test_telemetry_requires_all_three_features(self) -> None:
        event = load_json(EXAMPLES / "telemetry.json")
        del event["features"]["humidity_pct"]

        with self.assertRaises(ValidationError):
            validator_for("telemetry.schema.json").validate(event)

    def test_telemetry_rejects_out_of_range_humidity(self) -> None:
        event = load_json(EXAMPLES / "telemetry.json")
        event["features"]["humidity_pct"] = 101

        with self.assertRaises(ValidationError):
            validator_for("telemetry.schema.json").validate(event)

    def test_telemetry_does_not_leak_ground_truth(self) -> None:
        event = load_json(EXAMPLES / "telemetry.json")
        event["scenario"] = "global"
        event["injected_drift"] = {"temperature_c": 5.0}

        with self.assertRaises(ValidationError):
            validator_for("telemetry.schema.json").validate(event)

    def test_edge_detection_only_accepts_known_features(self) -> None:
        event = load_json(EXAMPLES / "edge-detection.json")
        event["decisions"][0]["feature"] = "pressure_kpa"

        with self.assertRaises(ValidationError):
            validator_for("edge-detection.schema.json").validate(event)

    def test_edge_detection_requires_source_event_link(self) -> None:
        event = load_json(EXAMPLES / "edge-detection.json")
        del event["source_event_id"]

        with self.assertRaises(ValidationError):
            validator_for("edge-detection.schema.json").validate(event)

    def test_edge_detection_batch_requires_exactly_three_decisions(self) -> None:
        event = load_json(EXAMPLES / "edge-detection.json")
        event["decisions"].pop()

        with self.assertRaises(ValidationError):
            validator_for("edge-detection.schema.json").validate(event)

    def test_central_confidence_is_bounded(self) -> None:
        event = load_json(EXAMPLES / "central-detection.json")
        event["confidence"] = 1.1

        with self.assertRaises(ValidationError):
            validator_for("central-detection.schema.json").validate(event)

    def test_central_metrics_require_every_feature(self) -> None:
        event = load_json(EXAMPLES / "central-detection.json")
        del event["feature_metrics"]["vibration_rms"]

        with self.assertRaises(ValidationError):
            validator_for("central-detection.schema.json").validate(event)

    def test_duplicate_affected_nodes_are_rejected(self) -> None:
        event = load_json(EXAMPLES / "central-detection.json")
        event["affected_nodes"] = ["node_1", "node_1"]

        with self.assertRaises(ValidationError):
            validator_for("central-detection.schema.json").validate(event)

    def test_invalid_timestamp_is_rejected(self) -> None:
        event = copy.deepcopy(load_json(EXAMPLES / "telemetry.json"))
        event["event_time"] = "31 July at noon"

        with self.assertRaises(ValidationError):
            validator_for("telemetry.schema.json").validate(event)

    def test_ground_truth_minor_version_remains_backward_compatible(self) -> None:
        event = load_json(EXAMPLES / "ground-truth.json")
        event["schema_version"] = "1.0.0"
        del event["drift_kind"]

        validator_for("ground-truth.schema.json").validate(event)


if __name__ == "__main__":
    unittest.main()
