import json
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path

from jsonschema import Draft202012Validator, FormatChecker

from apps.edge_node.config import EdgeConfig
from apps.edge_node.publishers import (
    EDGE_DRIFT_TOPIC,
    GROUND_TRUTH_TOPIC,
    TELEMETRY_TOPIC,
    MemoryPublisher,
)
from apps.edge_node.service import EdgeNodeService


ROOT = Path(__file__).resolve().parents[2]
CONTRACTS = ROOT / "contracts"
SCHEMAS_BY_TOPIC = {
    TELEMETRY_TOPIC: "telemetry.schema.json",
    EDGE_DRIFT_TOPIC: "edge-detection.schema.json",
    GROUND_TRUTH_TOPIC: "ground-truth.schema.json",
}


def validate_record(record: dict) -> None:
    schema_path = CONTRACTS / SCHEMAS_BY_TOPIC[record["topic"]]
    with schema_path.open(encoding="utf-8") as handle:
        schema = json.load(handle)
    Draft202012Validator(
        schema,
        format_checker=FormatChecker(),
    ).validate(record["value"])


class EdgeNodeServiceTests(unittest.TestCase):
    def test_completed_sample_updates_health_file(self) -> None:
        with tempfile.TemporaryDirectory() as directory:
            health_file = Path(directory) / "health"
            service = EdgeNodeService(
                EdgeConfig(health_file=str(health_file)),
                MemoryPublisher(),
            )

            service.process_sample(0, datetime(2026, 7, 31, tzinfo=timezone.utc))

            self.assertEqual(health_file.read_text(encoding="utf-8"), "node_1 1\n")

    def test_every_detector_emits_contract_compliant_records(self) -> None:
        timestamp = datetime(2026, 7, 31, tzinfo=timezone.utc)
        for detector_name in ("adwin", "page_hinkley", "kswin"):
            with self.subTest(detector=detector_name):
                publisher = MemoryPublisher()
                service = EdgeNodeService(
                    EdgeConfig(detector_name=detector_name),
                    publisher,
                )
                service.process_sample(0, timestamp)
                for record in publisher.records:
                    validate_record(record)

    def test_vae_emits_neural_context_without_changing_batch_rate(self) -> None:
        publisher = MemoryPublisher()
        service = EdgeNodeService(
            EdgeConfig(
                detector_name="vae",
                vae_window_size=2,
                vae_warmup_samples=10,
            ),
            publisher,
        )

        service.process_sample(0, datetime(2026, 8, 4, tzinfo=timezone.utc))

        batch = next(
            record["value"]
            for record in publisher.records
            if record["topic"] == EDGE_DRIFT_TOPIC
        )
        self.assertEqual(batch["schema_version"], "3.0.0")
        self.assertEqual(batch["neural_context"]["training_state"], "warming_up")
        with (CONTRACTS / "edge-neural-detection.schema.json").open(encoding="utf-8") as handle:
            schema = json.load(handle)
        Draft202012Validator(schema, format_checker=FormatChecker()).validate(batch)

    def test_sample_emits_one_telemetry_and_one_local_decision_batch(self) -> None:
        publisher = MemoryPublisher()
        service = EdgeNodeService(EdgeConfig(scenario="none"), publisher)

        service.process_sample(0.0, datetime(2026, 7, 31, tzinfo=timezone.utc))

        topics = [record["topic"] for record in publisher.records]
        self.assertEqual(topics.count(TELEMETRY_TOPIC), 1)
        self.assertEqual(topics.count(EDGE_DRIFT_TOPIC), 1)
        self.assertNotIn(GROUND_TRUTH_TOPIC, topics)
        for record in publisher.records:
            validate_record(record)
        batch = next(
            record["value"]
            for record in publisher.records
            if record["topic"] == EDGE_DRIFT_TOPIC
        )
        self.assertEqual(len(batch["decisions"]), 3)
        self.assertEqual(
            {decision["feature"] for decision in batch["decisions"]},
            {"temperature_c", "vibration_rms", "humidity_pct"},
        )

    def test_drift_start_emits_ground_truth_once_on_separate_topic(self) -> None:
        publisher = MemoryPublisher()
        config = EdgeConfig(
            scenario="local",
            node_id="node_1",
            drift_start_seconds=5,
        )
        service = EdgeNodeService(config, publisher)
        timestamp = datetime(2026, 7, 31, tzinfo=timezone.utc)

        service.process_sample(4.9, timestamp)
        service.process_sample(5.0, timestamp)
        service.process_sample(5.1, timestamp)

        truth_records = [
            record
            for record in publisher.records
            if record["topic"] == GROUND_TRUTH_TOPIC
        ]
        self.assertEqual(len(truth_records), 1)
        self.assertEqual(truth_records[0]["key"], config.experiment_id)
        self.assertEqual(truth_records[0]["value"]["drift_kind"], "mean")
        self.assertEqual(truth_records[0]["value"]["schema_version"], "1.1.0")
        validate_record(truth_records[0])

    def test_telemetry_never_contains_ground_truth_fields(self) -> None:
        publisher = MemoryPublisher()
        service = EdgeNodeService(
            EdgeConfig(scenario="global", drift_start_seconds=0),
            publisher,
        )

        service.process_sample(1.0, datetime(2026, 7, 31, tzinfo=timezone.utc))

        telemetry = next(
            record["value"]
            for record in publisher.records
            if record["topic"] == TELEMETRY_TOPIC
        )
        self.assertNotIn("scenario", telemetry)
        self.assertNotIn("injected_drift", telemetry)

    def test_only_node_one_declares_shared_global_ground_truth(self) -> None:
        timestamp = datetime(2026, 7, 31, tzinfo=timezone.utc)
        coordinator_output = MemoryPublisher()
        other_node_output = MemoryPublisher()
        coordinator = EdgeNodeService(
            EdgeConfig(node_id="node_1", scenario="global", drift_start_seconds=0),
            coordinator_output,
        )
        other_node = EdgeNodeService(
            EdgeConfig(node_id="node_4", scenario="global", drift_start_seconds=0),
            other_node_output,
        )

        coordinator.process_sample(0, timestamp)
        other_node.process_sample(0, timestamp)

        self.assertEqual(
            sum(r["topic"] == GROUND_TRUTH_TOPIC for r in coordinator_output.records),
            1,
        )
        self.assertEqual(
            sum(r["topic"] == GROUND_TRUTH_TOPIC for r in other_node_output.records),
            0,
        )

    def test_mixed_ground_truth_names_the_minority_cohort_once(self) -> None:
        timestamp = datetime(2026, 7, 31, tzinfo=timezone.utc)
        coordinator_output = MemoryPublisher()
        other_node_output = MemoryPublisher()
        coordinator = EdgeNodeService(
            EdgeConfig(node_id="node_1", scenario="mixed", drift_start_seconds=0),
            coordinator_output,
        )
        other_node = EdgeNodeService(
            EdgeConfig(node_id="node_2", scenario="mixed", drift_start_seconds=0),
            other_node_output,
        )

        coordinator.process_sample(0, timestamp)
        other_node.process_sample(0, timestamp)

        truth = next(
            record["value"]
            for record in coordinator_output.records
            if record["topic"] == GROUND_TRUTH_TOPIC
        )
        self.assertEqual(truth["scope"], "mixed")
        self.assertEqual(truth["affected_nodes"], ["node_1", "node_2"])
        self.assertFalse(
            any(r["topic"] == GROUND_TRUTH_TOPIC for r in other_node_output.records)
        )
        validate_record(
            next(
                record
                for record in coordinator_output.records
                if record["topic"] == GROUND_TRUTH_TOPIC
            )
        )
