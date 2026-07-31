import unittest

from apps.edge_node.config import EdgeConfig
from apps.edge_node.signals import SignalGenerator, drift_fraction


class SignalGeneratorTests(unittest.TestCase):
    def test_every_sample_has_three_bounded_features(self) -> None:
        values = SignalGenerator(EdgeConfig()).values_at(12.5)

        self.assertEqual(
            set(values),
            {"temperature_c", "vibration_rms", "humidity_pct"},
        )
        self.assertGreaterEqual(values["vibration_rms"], 0)
        self.assertGreaterEqual(values["humidity_pct"], 0)
        self.assertLessEqual(values["humidity_pct"], 100)

    def test_nodes_have_heterogeneous_baselines(self) -> None:
        first = SignalGenerator(EdgeConfig(node_id="node_1", random_seed=10))
        fourth = SignalGenerator(EdgeConfig(node_id="node_4", random_seed=10))

        first_values = first.values_at(0)
        fourth_values = fourth.values_at(0)

        self.assertAlmostEqual(
            fourth_values["temperature_c"] - first_values["temperature_c"],
            15.0,
            places=5,
        )
        self.assertAlmostEqual(
            fourth_values["humidity_pct"] - first_values["humidity_pct"],
            12.0,
            places=5,
        )

    def test_local_drift_changes_only_the_selected_node(self) -> None:
        affected_config = EdgeConfig(
            node_id="node_1",
            scenario="local",
            drift_start_seconds=10,
            random_seed=20,
        )
        clean_config = EdgeConfig(
            node_id="node_1",
            scenario="none",
            drift_start_seconds=10,
            random_seed=20,
        )
        unaffected_config = EdgeConfig(
            node_id="node_2",
            scenario="local",
            drift_start_seconds=10,
            random_seed=20,
        )
        node_two_clean = EdgeConfig(
            node_id="node_2",
            scenario="none",
            drift_start_seconds=10,
            random_seed=20,
        )

        affected = SignalGenerator(affected_config).values_at(11)
        clean = SignalGenerator(clean_config).values_at(11)
        unaffected = SignalGenerator(unaffected_config).values_at(11)
        clean_node_two = SignalGenerator(node_two_clean).values_at(11)

        self.assertAlmostEqual(affected["temperature_c"] - clean["temperature_c"], 5.0)
        self.assertEqual(unaffected, clean_node_two)

    def test_gradual_and_exponential_shapes_reach_target(self) -> None:
        self.assertEqual(drift_fraction("gradual", -1), 0)
        self.assertEqual(drift_fraction("gradual", 15), 0.5)
        self.assertEqual(drift_fraction("gradual", 30), 1)
        self.assertGreater(drift_fraction("exponential", 15), 0)
        self.assertLess(drift_fraction("exponential", 15), 0.5)
        self.assertAlmostEqual(drift_fraction("exponential", 30), 1)
