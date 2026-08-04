import os
import unittest
from unittest.mock import patch

from apps.central_processor.config import CentralConfig


class CentralConfigTests(unittest.TestCase):
    def test_environment_configuration(self):
        with patch.dict(
            os.environ,
            {
                "EXPECTED_NODES": "5",
                "CENTRAL_WINDOW_SECONDS": "30",
                "CENTRAL_GLOBAL_NODE_RATIO": "0.8",
                "CENTRAL_MODEL": "attention",
            },
            clear=True,
        ):
            config = CentralConfig.from_environment()
        self.assertEqual(config.expected_nodes, 5)
        self.assertEqual(config.window_seconds, 30)
        self.assertEqual(config.global_node_ratio, 0.8)
        self.assertEqual(config.edge_drift_topic, "drift.edge.v2")
        self.assertEqual(config.model_name, "attention")

    def test_invalid_threshold_is_rejected(self):
        with self.assertRaisesRegex(ValueError, "GLOBAL_NODE_RATIO"):
            CentralConfig(global_node_ratio=1.1).validate()

if __name__ == "__main__":
    unittest.main()
