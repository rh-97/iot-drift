from __future__ import annotations

import hashlib
import math
import random
from dataclasses import dataclass

from .config import EdgeConfig, FEATURE_NAMES


@dataclass(frozen=True)
class FeatureProfile:
    baseline: float
    trend_per_second: float
    seasonal_amplitude: float
    seasonal_period_seconds: float
    noise_sigma: float
    drift_magnitude: float
    minimum: float
    maximum: float
    correlation_seconds: float
    random_walk_sigma: float
    maximum_wander: float
    transient_rate_per_minute: float
    transient_magnitude: float
    transient_decay_seconds: float
    shared_environment_sensitivity: float
    secondary_harmonic_ratio: float


def profiles_for_node(node_number: int) -> dict[str, FeatureProfile]:
    """Return plausible feature scales for one heterogeneous IoT node."""
    offset = node_number - 1
    return {
        "temperature_c": FeatureProfile(
            baseline=20.0 + 5.0 * offset,
            trend_per_second=0.001,
            seasonal_amplitude=0.95,
            seasonal_period_seconds=75.0,
            noise_sigma=0.42,
            drift_magnitude=6.0,
            minimum=-50.0,
            maximum=150.0,
            correlation_seconds=2.5,
            random_walk_sigma=0.014,
            maximum_wander=0.65,
            transient_rate_per_minute=0.10,
            transient_magnitude=0.9,
            transient_decay_seconds=12.0,
            shared_environment_sensitivity=0.50,
            secondary_harmonic_ratio=0.22,
        ),
        "vibration_rms": FeatureProfile(
            baseline=0.40 + 0.15 * offset,
            trend_per_second=0.00005,
            seasonal_amplitude=0.055,
            seasonal_period_seconds=3.8,
            noise_sigma=0.055,
            drift_magnitude=0.60,
            minimum=0.0,
            maximum=100.0,
            correlation_seconds=0.35,
            random_walk_sigma=0.0015,
            maximum_wander=0.06,
            transient_rate_per_minute=0.80,
            transient_magnitude=0.22,
            transient_decay_seconds=1.2,
            shared_environment_sensitivity=0.012,
            secondary_harmonic_ratio=0.40,
        ),
        "humidity_pct": FeatureProfile(
            baseline=45.0 + 4.0 * offset,
            trend_per_second=-0.0005,
            seasonal_amplitude=1.1,
            seasonal_period_seconds=145.0,
            noise_sigma=0.65,
            drift_magnitude=9.0,
            minimum=0.0,
            maximum=100.0,
            correlation_seconds=5.0,
            random_walk_sigma=0.020,
            maximum_wander=1.0,
            transient_rate_per_minute=0.08,
            transient_magnitude=1.4,
            transient_decay_seconds=20.0,
            shared_environment_sensitivity=-0.55,
            secondary_harmonic_ratio=0.15,
        ),
    }


def simple_profiles_for_node(node_number: int) -> dict[str, FeatureProfile]:
    """Return the original profiles used by the simple comparison model."""
    profiles = profiles_for_node(node_number)
    originals = {
        "temperature_c": (0.003, 1.5, 60.0, 0.35),
        "vibration_rms": (0.0002, 0.10, 5.0, 0.03),
        "humidity_pct": (-0.001, 3.0, 120.0, 0.60),
    }
    return {
        feature: FeatureProfile(
            **{
                **profile.__dict__,
                "trend_per_second": originals[feature][0],
                "seasonal_amplitude": originals[feature][1],
                "seasonal_period_seconds": originals[feature][2],
                "noise_sigma": originals[feature][3],
            }
        )
        for feature, profile in profiles.items()
    }


def drift_fraction(shape: str, seconds_since_start: float) -> float:
    """Return the proportion of target drift reached after injection begins."""
    if seconds_since_start < 0:
        return 0.0
    if shape == "step":
        return 1.0
    progress = min(seconds_since_start / 30.0, 1.0)
    if shape == "gradual":
        return progress
    if shape == "exponential":
        return math.expm1(3.0 * progress) / math.expm1(3.0)
    raise ValueError(f"unsupported drift shape: {shape}")


@dataclass
class FeatureState:
    noise: float = 0.0
    wander: float = 0.0
    transient: float = 0.0


class SignalGenerator:
    """Generate reproducible, stateful multivariate signals for one edge node."""

    _REGIME_OFFSETS = {
        "idle": {"temperature_c": -0.35, "vibration_rms": -0.16, "humidity_pct": 0.20},
        "normal": {"temperature_c": 0.0, "vibration_rms": 0.0, "humidity_pct": 0.0},
        "loaded": {"temperature_c": 0.50, "vibration_rms": 0.20, "humidity_pct": -0.25},
    }

    def __init__(self, config: EdgeConfig) -> None:
        self.config = config
        self.profiles = profiles_for_node(config.node_number)
        self._random = {
            feature: random.Random(config.random_seed + index * 10_003)
            for index, feature in enumerate(FEATURE_NAMES)
        }
        self._parameters = {
            feature: self._node_parameters(feature, index)
            for index, feature in enumerate(FEATURE_NAMES)
        }
        self._states = {feature: FeatureState() for feature in FEATURE_NAMES}
        self._system_random = random.Random(config.random_seed + 91_907)
        self._regime = "normal"
        self._last_elapsed_seconds: float | None = None
        digest = hashlib.sha256(config.experiment_id.encode("utf-8")).digest()
        self._environment_phase = int.from_bytes(digest[:8], "big") / 2**64 * 2 * math.pi

    def _node_parameters(self, feature: str, index: int) -> dict[str, float]:
        rng = random.Random(self.config.random_seed + 50_021 + index * 7_919)
        return {
            "phase": rng.uniform(0.0, 2.0 * math.pi),
            "period_scale": rng.uniform(0.88, 1.12),
            "amplitude_scale": rng.uniform(0.80, 1.22),
            "trend_scale": rng.uniform(0.75, 1.25),
            "secondary_phase": rng.uniform(0.0, 2.0 * math.pi),
            "regime_scale": rng.uniform(0.85, 1.15),
        }

    def drift_amount(self, feature: str, elapsed_seconds: float) -> float:
        if not self.config.drift_applies_to_node:
            return 0.0
        if feature not in self.config.drift_features:
            return 0.0
        fraction = drift_fraction(
            self.config.drift_shape,
            elapsed_seconds - self.config.drift_start_seconds,
        )
        direction = 1.0 if self.config.drift_direction == "increase" else -1.0
        return direction * self.profiles[feature].drift_magnitude * fraction

    def values_at(self, elapsed_seconds: float) -> dict[str, float]:
        if self.config.signal_variability == "simple":
            return self._simple_values_at(elapsed_seconds)
        dt = self._elapsed_step(elapsed_seconds)
        self._update_regime(dt)
        values = {
            feature: self._realistic_value(feature, elapsed_seconds, dt)
            for feature in FEATURE_NAMES
        }
        self._last_elapsed_seconds = elapsed_seconds
        return values

    def _elapsed_step(self, elapsed_seconds: float) -> float:
        if self._last_elapsed_seconds is None:
            return 1.0 / self.config.sample_rate_hz
        if elapsed_seconds < self._last_elapsed_seconds:
            raise ValueError("elapsed_seconds must be monotonic")
        return max(elapsed_seconds - self._last_elapsed_seconds, 1e-9)

    def _update_regime(self, dt: float) -> None:
        transition_probability = 1.0 - math.exp(-0.45 * dt / 60.0)
        if self._system_random.random() >= transition_probability:
            return
        choices = {
            "idle": ("normal", "loaded"),
            "normal": ("idle", "loaded"),
            "loaded": ("normal", "idle"),
        }
        self._regime = self._system_random.choice(choices[self._regime])

    def _realistic_value(self, feature: str, elapsed_seconds: float, dt: float) -> float:
        profile = self.profiles[feature]
        parameters = self._parameters[feature]
        state = self._states[feature]
        rng = self._random[feature]

        rho = math.exp(-dt / profile.correlation_seconds)
        state.noise = rho * state.noise + rng.gauss(
            0.0, profile.noise_sigma * math.sqrt(max(1.0 - rho * rho, 0.0))
        )
        state.wander = min(
            max(
                state.wander + rng.gauss(0.0, profile.random_walk_sigma * math.sqrt(dt)),
                -profile.maximum_wander,
            ),
            profile.maximum_wander,
        )
        state.transient *= math.exp(-dt / profile.transient_decay_seconds)
        transient_probability = 1.0 - math.exp(
            -profile.transient_rate_per_minute
            * self.config.transient_rate_multiplier
            * dt
            / 60.0
        )
        if rng.random() < transient_probability:
            direction = 1.0 if feature == "vibration_rms" else rng.choice((-1.0, 1.0))
            state.transient += direction * profile.transient_magnitude * rng.uniform(0.65, 1.35)

        period = profile.seasonal_period_seconds * parameters["period_scale"]
        angle = 2.0 * math.pi * elapsed_seconds / period + parameters["phase"]
        seasonality = profile.seasonal_amplitude * parameters["amplitude_scale"] * (
            math.sin(angle)
            + profile.secondary_harmonic_ratio
            * math.sin(2.0 * angle + parameters["secondary_phase"])
        )
        environment = self._shared_environment(elapsed_seconds)
        regime = (
            self._REGIME_OFFSETS[self._regime][feature]
            * parameters["regime_scale"]
        )
        value = (
            profile.baseline
            + profile.trend_per_second * parameters["trend_scale"] * elapsed_seconds
            + seasonality
            + profile.shared_environment_sensitivity
            * self.config.shared_environment_strength
            * environment
            + state.noise
            + state.wander
            + state.transient
            + regime
            + self.drift_amount(feature, elapsed_seconds)
        )
        if feature == "vibration_rms" and self._regime == "idle":
            value += state.noise * 0.35
        return round(min(max(value, profile.minimum), profile.maximum), 6)

    def _shared_environment(self, elapsed_seconds: float) -> float:
        primary = math.sin(2.0 * math.pi * elapsed_seconds / 190.0 + self._environment_phase)
        secondary = 0.35 * math.sin(
            2.0 * math.pi * elapsed_seconds / 53.0 + self._environment_phase * 0.7
        )
        return primary + secondary

    def _simple_values_at(self, elapsed_seconds: float) -> dict[str, float]:
        values: dict[str, float] = {}
        profiles = simple_profiles_for_node(self.config.node_number)
        for feature in FEATURE_NAMES:
            profile = profiles[feature]
            trend = profile.trend_per_second * elapsed_seconds
            seasonality = profile.seasonal_amplitude * math.sin(
                2.0 * math.pi * elapsed_seconds / profile.seasonal_period_seconds
            )
            noise = self._random[feature].gauss(0.0, profile.noise_sigma)
            value = (
                profile.baseline
                + trend
                + seasonality
                + noise
                + self.drift_amount(feature, elapsed_seconds)
            )
            values[feature] = round(min(max(value, profile.minimum), profile.maximum), 6)
        return values

    def target_drift_magnitudes(self) -> dict[str, float]:
        return {
            feature: self.profiles[feature].drift_magnitude
            for feature in self.config.drift_features
        }
