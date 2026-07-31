import unittest

from apps.edge_node.config import EdgeConfig, FEATURE_NAMES
from apps.edge_node.detectors import DetectorBank, create_detector


class DetectorTests(unittest.TestCase):
    def test_all_existing_detector_models_can_be_created(self) -> None:
        for name in ("adwin", "page_hinkley", "kswin"):
            with self.subTest(detector=name):
                self.assertIsNotNone(create_detector(name, seed=42))

    def test_detector_bank_has_one_independent_model_per_feature(self) -> None:
        bank = DetectorBank(EdgeConfig(detector_name="adwin"))

        self.assertEqual(set(bank.detectors), set(FEATURE_NAMES))
        self.assertEqual(
            len({id(detector.model) for detector in bank.detectors.values()}),
            3,
        )

    def test_detector_result_has_stable_shape(self) -> None:
        bank = DetectorBank(EdgeConfig(detector_name="adwin"))

        result = bank.update("temperature_c", 20.0)

        self.assertFalse(result.drift_detected)
        self.assertAlmostEqual(result.baseline_estimate, 20.0)
        self.assertIsInstance(result.score, float)
