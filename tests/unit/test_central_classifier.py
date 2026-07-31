import unittest
from datetime import datetime, timedelta, timezone

from apps.central_processor.classifier import ConsensusClassifier, JoinedRecord
from apps.central_processor.config import CentralConfig
from tests.unit.test_event_contracts import validator_for


START = datetime(2026, 7, 31, 12, 0, tzinfo=timezone.utc)


def window_records(drift_by_feature=None, node_count=4):
    drift_by_feature = drift_by_feature or {}
    records = []
    for sequence in range(4):
        for node_number in range(1, node_count + 1):
            node_id = f"node_{node_number}"
            for feature_number, feature in enumerate(
                ("temperature_c", "vibration_rms", "humidity_pct")
            ):
                baseline = 10.0 * (feature_number + 1) + node_number
                drifted = node_id in drift_by_feature.get(feature, set())
                drift_magnitude = {
                    "temperature_c": 5.0,
                    "vibration_rms": 0.5,
                    "humidity_pct": 8.0,
                }[feature]
                records.append(
                    JoinedRecord(
                        node_id=node_id,
                        source_event_id=f"event-{sequence}-{node_id}",
                        sequence=sequence,
                        feature=feature,
                        observed_value=(
                            baseline + sequence + (drift_magnitude if drifted else 0.0)
                        ),
                        baseline_estimate=baseline,
                        drift_detected=drifted,
                    )
                )
    return records


class ConsensusClassifierTests(unittest.TestCase):
    def setUp(self):
        self.classifier = ConsensusClassifier(CentralConfig(expected_nodes=4))

    def classify(self, records):
        return self.classifier.classify(
            "experiment-1", START, START + timedelta(seconds=10), records
        )

    def test_no_edge_votes_is_normal(self):
        result = self.classify(window_records())
        self.assertEqual(result["classification"], "normal")
        self.assertEqual(result["observed_nodes"], 4)
        self.assertEqual(result["input_event_count"], 16)
        self.assertEqual(result["affected_nodes"], [])

    def test_one_affected_node_is_local(self):
        result = self.classify(
            window_records({"temperature_c": {"node_1"}})
        )
        self.assertEqual(result["classification"], "local_drift")
        self.assertEqual(result["affected_nodes"], ["node_1"])
        self.assertEqual(result["affected_features"], ["temperature_c"])
        self.assertEqual(
            result["feature_metrics"]["temperature_c"]["consensus_ratio"], 0.25
        )

    def test_shared_feature_vote_from_majority_is_global(self):
        result = self.classify(
            window_records(
                {"temperature_c": {"node_1", "node_2", "node_3", "node_4"}}
            )
        )
        self.assertEqual(result["classification"], "global_drift")
        self.assertEqual(result["confidence"], 1.0)

    def test_inconsistent_multi_node_votes_are_mixed(self):
        result = self.classify(
            window_records(
                {
                    "temperature_c": {"node_1"},
                    "humidity_pct": {"node_2"},
                }
            )
        )
        self.assertEqual(result["classification"], "mixed_drift")

    def test_missing_nodes_take_priority_over_drift_vote(self):
        result = self.classify(
            window_records({"temperature_c": {"node_1"}}, node_count=2)
        )
        self.assertEqual(result["classification"], "insufficient_data")
        self.assertEqual(result["confidence"], 0.5)

    def test_statistics_and_event_id_are_deterministic(self):
        records = window_records()
        first = self.classify(records)
        second = self.classify(records)
        temperature = first["feature_metrics"]["temperature_c"]
        self.assertEqual(first["event_id"], second["event_id"])
        self.assertAlmostEqual(temperature["mean_shift"], 1.5)
        self.assertAlmostEqual(temperature["average_correlation"], 1.0)
        self.assertIsNotNone(temperature["cross_sectional_stddev"])
        validator_for("central-detection.schema.json").validate(first)

    def test_uncorroborated_edge_pulse_does_not_raise_network_alert(self):
        records = window_records()
        records[0] = JoinedRecord(
            **{
                **records[0].__dict__,
                "drift_detected": True,
                "observed_value": records[0].baseline_estimate + 0.5,
            }
        )
        result = self.classify(records)
        self.assertEqual(result["classification"], "normal")


if __name__ == "__main__":
    unittest.main()
