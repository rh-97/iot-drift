import unittest
from datetime import datetime, timedelta, timezone

from apps.central_processor.classifier import ConsensusClassifier, JoinedRecord
from apps.central_processor.config import CentralConfig
from apps.edge_node.config import EdgeConfig, FEATURE_NAMES
from apps.edge_node.detectors import DetectorBank
from apps.edge_node.signals import SignalGenerator


START = datetime(2026, 8, 2, tzinfo=timezone.utc)


def simulated_classifications(
    scenario: str,
    experiment_id: str,
    duration_seconds: int = 120,
) -> list[str]:
    sample_rate_hz = 5
    configs = [
        EdgeConfig(
            node_id=f"node_{number}",
            expected_nodes=4,
            experiment_id=experiment_id,
            sample_rate_hz=sample_rate_hz,
            random_seed=number * 101,
            scenario=scenario,
            drift_start_seconds=15,
        )
        for number in range(1, 5)
    ]
    generators = [SignalGenerator(config) for config in configs]
    detectors = [DetectorBank(config) for config in configs]
    classifier = ConsensusClassifier(CentralConfig(expected_nodes=4))
    records: list[JoinedRecord] = []
    classifications = []

    for sample in range(duration_seconds * sample_rate_hz):
        elapsed = sample / sample_rate_hz
        for node_index, (generator, detector) in enumerate(
            zip(generators, detectors)
        ):
            values = generator.values_at(elapsed)
            for feature in FEATURE_NAMES:
                result = detector.update(feature, values[feature])
                records.append(
                    JoinedRecord(
                        node_id=configs[node_index].node_id,
                        source_event_id=f"{node_index}-{sample}",
                        sequence=sample,
                        feature=feature,
                        observed_value=values[feature],
                        baseline_estimate=result.baseline_estimate,
                        drift_detected=result.drift_detected,
                    )
                )
        if (sample + 1) % (sample_rate_hz * 10) != 0:
            continue
        window_end = START + timedelta(seconds=elapsed)
        event = classifier.classify(
            experiment_id,
            window_end - timedelta(seconds=10),
            window_end,
            records,
        )
        classifications.append(event["classification"])
        records = []
    return classifications


class SignalClassificationTests(unittest.TestCase):
    def test_normal_variability_does_not_become_drift_across_environment_phases(self):
        for experiment_id in (
            "demo-001",
            "calibration-0",
            "calibration-10",
            "validation-probe",
        ):
            with self.subTest(experiment_id=experiment_id):
                self.assertEqual(
                    set(simulated_classifications("none", experiment_id)),
                    {"normal"},
                )

    def test_default_drift_scenarios_remain_detectable(self):
        expected = {
            "local": "local_drift",
            "global": "global_drift",
            "mixed": "mixed_drift",
        }
        for scenario, classification in expected.items():
            with self.subTest(scenario=scenario):
                self.assertIn(
                    classification,
                    simulated_classifications(scenario, f"calibration-{scenario}"),
                )


if __name__ == "__main__":
    unittest.main()
