import statistics
import unittest

from apps.edge_node.config import EdgeConfig
from apps.edge_node.signals import SignalGenerator, drift_fraction


class SignalGeneratorTests(unittest.TestCase):
    @staticmethod
    def generated_series(
        duration_seconds: int = 300,
        sample_rate_hz: int = 10,
    ) -> dict[str, list[list[float]]]:
        generators = [
            SignalGenerator(
                EdgeConfig(
                    node_id=f"node_{number}",
                    random_seed=number * 101,
                    sample_rate_hz=sample_rate_hz,
                )
            )
            for number in range(1, 5)
        ]
        series = {
            feature: [[] for _ in generators]
            for feature in ("temperature_c", "vibration_rms", "humidity_pct")
        }
        for sample in range(duration_seconds * sample_rate_hz):
            elapsed = sample / sample_rate_hz
            for index, generator in enumerate(generators):
                values = generator.values_at(elapsed)
                for feature in series:
                    series[feature][index].append(values[feature])
        return series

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

    def test_same_seed_reproduces_the_complete_stateful_sequence(self) -> None:
        config = EdgeConfig(random_seed=777)
        first = SignalGenerator(config)
        second = SignalGenerator(config)

        first_values = [first.values_at(index / 10) for index in range(500)]
        second_values = [second.values_at(index / 10) for index in range(500)]

        self.assertEqual(first_values, second_values)

    def test_realistic_nodes_do_not_share_one_parallel_waveform(self) -> None:
        series = self.generated_series()

        for feature, nodes in series.items():
            correlations = [
                statistics.correlation(nodes[left], nodes[right])
                for left in range(len(nodes))
                for right in range(left + 1, len(nodes))
            ]
            with self.subTest(feature=feature):
                self.assertLess(max(correlations), 0.90)

    def test_colored_variability_survives_ten_second_aggregation(self) -> None:
        series = self.generated_series()
        bucket_size = 100

        for feature, nodes in series.items():
            for node_index, raw in enumerate(nodes):
                aggregated = [
                    statistics.fmean(raw[start : start + bucket_size])
                    for start in range(0, len(raw), bucket_size)
                ]
                with self.subTest(feature=feature, node=node_index + 1):
                    self.assertGreater(statistics.correlation(raw[:-1], raw[1:]), 0.70)
                    self.assertGreater(
                        statistics.pstdev(aggregated),
                        statistics.pstdev(raw) * 0.25,
                    )

    def test_elapsed_time_must_be_monotonic_for_stateful_model(self) -> None:
        generator = SignalGenerator(EdgeConfig())
        generator.values_at(1.0)

        with self.assertRaises(ValueError):
            generator.values_at(0.9)
