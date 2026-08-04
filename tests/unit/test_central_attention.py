import unittest
import tempfile
from datetime import datetime, timedelta, timezone

from apps.central_processor.attention import AttentionDriftClassifier
from apps.central_processor.config import CentralConfig
from tests.unit.test_event_contracts import validator_for


FEATURES = ("temperature_c", "vibration_rms", "humidity_pct")


def records(sequence: int, latent_shift: float = 0.0, drift: bool = False):
    result = []
    for node_number in range(1, 5):
        for feature_number, feature in enumerate(FEATURES):
            result.append(
                {
                    "node_id": f"node_{node_number}",
                    "source_event_id": f"source-{node_number}-{sequence}",
                    "sequence": sequence,
                    "feature": feature,
                    "observed_value": 10.0 + feature_number + latent_shift,
                    "baseline_estimate": 10.0 + feature_number,
                    "drift_detected": drift,
                    "neural_ready": True,
                    "neural_training_state": "adaptive",
                    "latent_mean": [
                        0.1 * node_number + latent_shift,
                        0.2 + latent_shift,
                        -0.1 + latent_shift,
                    ],
                    "reconstruction_error": 0.05 + abs(latent_shift),
                }
            )
    return result


class AttentionDriftClassifierTests(unittest.TestCase):
    def setUp(self):
        self.config = CentralConfig(
            model_name="attention",
            attention_warmup_windows=3,
            attention_persistence=2,
            attention_online_learning=False,
        )
        self.classifier = AttentionDriftClassifier(self.config)
        self.start = datetime(2026, 8, 4, tzinfo=timezone.utc)

    def classify(self, sequence, latent_shift=0.0, drift=False):
        start = self.start + timedelta(seconds=sequence * 10)
        return self.classifier.classify(
            "attention-test",
            start,
            start + timedelta(seconds=10),
            records(sequence, latent_shift, drift),
        )

    def test_warmup_produces_contract_compliant_normal_events(self):
        event = self.classify(0)
        self.assertEqual(event["classification"], "normal")
        self.assertEqual(event["model"]["parameters"]["training_state"], "warming_up")
        validator_for("central-detection.schema.json").validate(event)

    def test_persistent_coordinated_shift_becomes_global_drift(self):
        for sequence in range(3):
            self.classify(sequence)
        self.classify(3, latent_shift=3.0, drift=True)
        event = self.classify(4, latent_shift=3.0, drift=True)

        self.assertEqual(event["classification"], "global_drift")
        self.assertEqual(event["affected_nodes"], ["node_1", "node_2", "node_3", "node_4"])
        self.assertGreater(
            event["model"]["parameters"]["global_score"],
            event["model"]["parameters"]["threshold"],
        )
        validator_for("central-detection.schema.json").validate(event)

    def test_missing_majority_is_insufficient_data(self):
        event = self.classifier.classify(
            "missing-test", self.start, self.start + timedelta(seconds=10), records(0)[:3]
        )
        self.assertEqual(event["classification"], "insufficient_data")

    def test_calibrated_reference_survives_restart(self):
        with tempfile.TemporaryDirectory() as directory:
            config = CentralConfig(
                model_name="attention",
                attention_warmup_windows=3,
                attention_state_path=f"{directory}/state.json",
            )
            classifier = AttentionDriftClassifier(config)
            for sequence in range(3):
                start = self.start + timedelta(seconds=sequence * 10)
                classifier.classify(
                    "restart-test", start, start + timedelta(seconds=10), records(sequence)
                )

            restored = AttentionDriftClassifier(config)
            state = restored.states["restart-test"]
            self.assertEqual(state.warmup_count, 3)
            self.assertIsNotNone(state.threshold)


if __name__ == "__main__":
    unittest.main()
