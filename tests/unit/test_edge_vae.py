import tempfile
import unittest
from pathlib import Path

from apps.edge_node.config import EdgeConfig, FEATURE_NAMES
from apps.edge_node.vae import OnlineVaeDetector


def sample(index: int, shifted: bool = False) -> dict[str, float]:
    offset = 20.0 if shifted else 0.0
    return {
        "temperature_c": 22.0 + (index % 5) * 0.01 + offset,
        "vibration_rms": 0.4 + (index % 3) * 0.002 + offset / 10,
        "humidity_pct": 48.0 + (index % 7) * 0.02 + offset,
    }


class OnlineVaeDetectorTests(unittest.TestCase):
    def config(self, **overrides):
        values = {
            "detector_name": "vae",
            "vae_window_size": 4,
            "vae_warmup_samples": 12,
            "vae_hidden_dim": 8,
            "vae_latent_dim": 3,
            "vae_persistence": 2,
            "vae_online_learning": False,
        }
        values.update(overrides)
        return EdgeConfig(**values)

    def test_waits_for_full_window_and_calibrates(self):
        detector = OnlineVaeDetector(self.config())
        for index in range(3):
            result = detector.update(sample(index))
            self.assertFalse(result.ready)

        for index in range(3, 20):
            result = detector.update(sample(index))

        self.assertTrue(result.ready)
        self.assertEqual(len(result.latent_mean), 3)
        self.assertIsNotNone(result.threshold)
        self.assertEqual(result.training_state, "frozen")

    def test_persistent_shift_triggers_all_affected_features(self):
        detector = OnlineVaeDetector(self.config())
        for index in range(24):
            detector.update(sample(index))
        detector.update(sample(25, shifted=True))
        result = detector.update(sample(26, shifted=True))

        self.assertTrue(all(result.drift_detected[name] for name in FEATURE_NAMES))
        self.assertGreater(result.total_reconstruction_error, result.threshold)

    def test_checkpoint_restores_model_and_calibration(self):
        with tempfile.TemporaryDirectory() as directory:
            config = self.config(vae_model_dir=directory)
            detector = OnlineVaeDetector(config)
            for index in range(16):
                detector.update(sample(index))
            checkpoint = Path(directory) / "demo-001-node_1.npz"
            self.assertTrue(checkpoint.exists())

            restored = OnlineVaeDetector(config)
            self.assertEqual(restored.training_windows, config.vae_warmup_samples)
            self.assertAlmostEqual(restored.threshold, detector.threshold)

    def test_non_finite_input_is_rejected(self):
        detector = OnlineVaeDetector(self.config())
        invalid = sample(0)
        invalid["temperature_c"] = float("nan")
        with self.assertRaisesRegex(ValueError, "finite"):
            detector.update(invalid)


if __name__ == "__main__":
    unittest.main()
