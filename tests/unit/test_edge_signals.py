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

    def test_nodes_have_irregular_heterogeneous_operating_points(self) -> None:
        nodes = [
            SignalGenerator(EdgeConfig(node_id=f"node_{number}", random_seed=10))
            .values_at(0)
            for number in range(1, 5)
        ]

        for feature, minimum_span in (
            ("temperature_c", 1.0),
            ("vibration_rms", 0.08),
            ("humidity_pct", 3.0),
        ):
            values = [node[feature] for node in nodes]
            consecutive_offsets = [
                round(right - left, 3) for left, right in zip(values, values[1:])
            ]
            with self.subTest(feature=feature):
                self.assertGreater(max(values) - min(values), minimum_span)
                self.assertGreater(len(set(consecutive_offsets)), 1)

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

        self.assertAlmostEqual(
            affected["temperature_c"] - clean["temperature_c"],
            SignalGenerator(affected_config).target_drift_magnitudes()["temperature_c"],
        )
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

    def test_shared_seed_pairs_signal_across_different_experiment_ids(self) -> None:
        first = SignalGenerator(
            EdgeConfig(experiment_id="baseline", random_seed=71, shared_random_seed=9001)
        )
        second = SignalGenerator(
            EdgeConfig(experiment_id="proposed", random_seed=71, shared_random_seed=9001)
        )

        first_values = [first.values_at(index / 10) for index in range(500)]
        second_values = [second.values_at(index / 10) for index in range(500)]

        self.assertEqual(first_values, second_values)

    def test_variance_drift_changes_spread_without_mean_shift(self) -> None:
        common = {
            "signal_variability": "simple",
            "sample_rate_hz": 10,
            "random_seed": 81,
            "shared_random_seed": 9001,
            "drift_start_seconds": 60,
            "drift_features": ("temperature_c",),
        }
        clean = SignalGenerator(EdgeConfig(scenario="none", **common))
        changed = SignalGenerator(
            EdgeConfig(
                scenario="global",
                drift_kind="variance",
                drift_variance_multiplier=2.0,
                **common,
            )
        )
        differences = []
        for sample in range(1200):
            elapsed = sample / 10
            clean_value = clean.values_at(elapsed)["temperature_c"]
            changed_value = changed.values_at(elapsed)["temperature_c"]
            if elapsed >= 60:
                differences.append(changed_value - clean_value)

        self.assertLess(abs(statistics.fmean(differences)), 0.08)
        self.assertGreater(statistics.pstdev(differences), 0.20)

    def test_correlation_drift_adds_cross_feature_dependence(self) -> None:
        common = {
            "signal_variability": "simple",
            "sample_rate_hz": 10,
            "random_seed": 91,
            "shared_random_seed": 9001,
            "drift_start_seconds": 60,
            "drift_features": ("temperature_c", "vibration_rms"),
        }
        clean = SignalGenerator(EdgeConfig(scenario="none", **common))
        changed = SignalGenerator(
            EdgeConfig(
                scenario="global",
                drift_kind="correlation",
                drift_correlation_strength=0.9,
                **common,
            )
        )
        temperature_delta = []
        vibration_delta = []
        for sample in range(1200):
            elapsed = sample / 10
            clean_values = clean.values_at(elapsed)
            changed_values = changed.values_at(elapsed)
            if elapsed >= 60:
                temperature_delta.append(
                    changed_values["temperature_c"] - clean_values["temperature_c"]
                )
                vibration_delta.append(
                    changed_values["vibration_rms"] - clean_values["vibration_rms"]
                )

        self.assertGreater(
            statistics.correlation(temperature_delta, vibration_delta), 0.55
        )
        self.assertLess(abs(statistics.fmean(temperature_delta)), 0.08)

    def test_realistic_nodes_do_not_share_one_parallel_waveform(self) -> None:
        series = self.generated_series()

        for feature, nodes in series.items():
            correlations = [
                statistics.correlation(nodes[left], nodes[right])
                for left in range(len(nodes))
                for right in range(left + 1, len(nodes))
            ]
            with self.subTest(feature=feature):
                self.assertLess(max(correlations), 0.92)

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

    def test_operating_regime_dwell_times_are_irregular(self) -> None:
        sample_rate_hz = 10
        generator = SignalGenerator(
            EdgeConfig(random_seed=444, sample_rate_hz=sample_rate_hz)
        )
        transitions = []
        previous = generator.current_regime
        for sample in range(900 * sample_rate_hz):
            generator.values_at(sample / sample_rate_hz)
            if generator.current_regime != previous:
                transitions.append(sample / sample_rate_hz)
                previous = generator.current_regime

        dwell_times = [right - left for left, right in zip(transitions, transitions[1:])]
        self.assertGreaterEqual(len(transitions), 5)
        self.assertGreater(statistics.pstdev(dwell_times), 8.0)

    def test_variance_changes_with_operating_conditions(self) -> None:
        series = self.generated_series(duration_seconds=600)
        window_size = 100

        for feature, nodes in series.items():
            for node_index, values in enumerate(nodes):
                rolling = [
                    statistics.pstdev(values[start : start + window_size])
                    for start in range(0, len(values), window_size)
                ]
                with self.subTest(feature=feature, node=node_index + 1):
                    self.assertGreater(max(rolling), min(rolling) * 1.35)

    def test_old_sinusoidal_periods_do_not_repeat_the_signal(self) -> None:
        legacy_periods = {
            "temperature_c": 60,
            "vibration_rms": 5,
            "humidity_pct": 120,
        }
        sample_rate_hz = 10
        series = self.generated_series(duration_seconds=600, sample_rate_hz=sample_rate_hz)

        for feature, nodes in series.items():
            lag = legacy_periods[feature] * sample_rate_hz
            for node_index, values in enumerate(nodes):
                correlation = statistics.correlation(values[:-lag], values[lag:])
                short_correlation = statistics.correlation(values[:-1], values[1:])
                with self.subTest(feature=feature, node=node_index + 1):
                    self.assertLess(correlation, short_correlation - 0.02)

    def test_elapsed_time_must_be_monotonic_for_stateful_model(self) -> None:
        generator = SignalGenerator(EdgeConfig())
        generator.values_at(1.0)

        with self.assertRaises(ValueError):
            generator.values_at(0.9)
