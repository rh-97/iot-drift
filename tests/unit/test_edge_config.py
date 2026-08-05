import unittest

from apps.edge_node.config import EdgeConfig


class EdgeConfigTests(unittest.TestCase):
    def test_local_scenario_only_applies_to_selected_node(self) -> None:
        affected = EdgeConfig(node_id="node_1", scenario="local")
        unaffected = EdgeConfig(node_id="node_2", scenario="local")

        self.assertTrue(affected.drift_applies_to_node)
        self.assertFalse(unaffected.drift_applies_to_node)

    def test_global_scenario_applies_to_every_node(self) -> None:
        self.assertTrue(
            EdgeConfig(node_id="node_4", scenario="global").drift_applies_to_node
        )

    def test_mixed_scenario_applies_to_a_minority_cohort(self) -> None:
        configs = [
            EdgeConfig(node_id=f"node_{number}", scenario="mixed")
            for number in range(1, 5)
        ]

        self.assertEqual(
            [config.node_id for config in configs if config.drift_applies_to_node],
            ["node_1", "node_2"],
        )
        self.assertEqual(configs[0].affected_node_ids, ("node_1", "node_2"))

    def test_mixed_scenario_needs_multiple_nodes(self) -> None:
        with self.assertRaises(ValueError):
            EdgeConfig(expected_nodes=1, scenario="mixed")

    def test_unknown_feature_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            EdgeConfig(drift_features=("pressure_kpa",))

    def test_invalid_sampling_rate_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            EdgeConfig(sample_rate_hz=0)

    def test_invalid_signal_variability_is_rejected(self) -> None:
        with self.assertRaises(ValueError):
            EdgeConfig(signal_variability="chaotic")

    def test_invalid_drift_kind_parameters_are_rejected(self) -> None:
        for values in (
            {"drift_kind": "frequency"},
            {"drift_variance_multiplier": 1.0},
            {"drift_correlation_strength": 1.0},
        ):
            with self.subTest(values=values), self.assertRaises(ValueError):
                EdgeConfig(**values)

    def test_signal_variability_controls_must_be_nonnegative(self) -> None:
        for values in (
            {"transient_rate_multiplier": -0.1},
            {"shared_environment_strength": -0.1},
        ):
            with self.subTest(values=values), self.assertRaises(ValueError):
                EdgeConfig(**values)

    def test_node_must_exist_in_expected_topology(self) -> None:
        with self.assertRaises(ValueError):
            EdgeConfig(node_id="node_5", expected_nodes=4)

    def test_contract_incompatible_identifiers_are_rejected_early(self) -> None:
        for values in (
            {"node_id": "node_0"},
            {"experiment_id": "contains spaces"},
            {"drift_features": ("temperature_c", "temperature_c")},
        ):
            with self.subTest(values=values), self.assertRaises(ValueError):
                EdgeConfig(**values)

    def test_health_file_must_be_absolute(self) -> None:
        with self.assertRaises(ValueError):
            EdgeConfig(health_file="relative-health-file")
