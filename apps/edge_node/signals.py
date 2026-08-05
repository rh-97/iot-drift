from __future__ import annotations

import hashlib
import math
import random
from dataclasses import dataclass

from .config import EdgeConfig, FEATURE_NAMES


@dataclass(frozen=True)
class FeatureProfile:
    """Physical response and disturbance scales for one sensor channel."""

    baseline: float
    response_seconds: float
    noise_sigma: float
    noise_correlation_seconds: float
    wander_sigma: float
    wander_reversion_seconds: float
    transient_rate_per_minute: float
    transient_magnitude: float
    transient_decay_seconds: float
    load_sensitivity: float
    environment_sensitivity: float
    drift_magnitude: float
    minimum: float
    maximum: float


def profiles_for_node(node_number: int) -> dict[str, FeatureProfile]:
    """Return stable but deliberately non-uniform traits for one physical node."""
    rng = random.Random(17_171 + node_number * 1_009)
    return {
        "temperature_c": FeatureProfile(
            baseline=23.0 + rng.uniform(-3.2, 3.2),
            response_seconds=rng.uniform(14.0, 26.0),
            noise_sigma=rng.uniform(0.16, 0.30),
            noise_correlation_seconds=rng.uniform(1.3, 3.4),
            wander_sigma=rng.uniform(0.35, 0.75),
            wander_reversion_seconds=rng.uniform(100.0, 240.0),
            transient_rate_per_minute=rng.uniform(0.18, 0.38),
            transient_magnitude=rng.uniform(0.8, 1.7),
            transient_decay_seconds=rng.uniform(7.0, 16.0),
            load_sensitivity=rng.uniform(3.4, 5.0),
            environment_sensitivity=rng.uniform(0.9, 1.8),
            drift_magnitude=4.0,
            minimum=-50.0,
            maximum=150.0,
        ),
        "vibration_rms": FeatureProfile(
            baseline=0.52 + rng.uniform(-0.22, 0.24),
            response_seconds=rng.uniform(0.6, 1.8),
            noise_sigma=rng.uniform(0.035, 0.075),
            noise_correlation_seconds=rng.uniform(0.15, 0.55),
            wander_sigma=rng.uniform(0.025, 0.065),
            wander_reversion_seconds=rng.uniform(25.0, 70.0),
            transient_rate_per_minute=rng.uniform(1.1, 2.5),
            transient_magnitude=rng.uniform(0.18, 0.48),
            transient_decay_seconds=rng.uniform(0.35, 1.4),
            load_sensitivity=rng.uniform(0.45, 0.80),
            environment_sensitivity=rng.uniform(0.01, 0.04),
            drift_magnitude=0.35,
            minimum=0.0,
            maximum=100.0,
        ),
        "humidity_pct": FeatureProfile(
            baseline=50.0 + rng.uniform(-8.0, 8.0),
            response_seconds=rng.uniform(24.0, 48.0),
            noise_sigma=rng.uniform(0.28, 0.58),
            noise_correlation_seconds=rng.uniform(3.0, 7.5),
            wander_sigma=rng.uniform(0.8, 1.7),
            wander_reversion_seconds=rng.uniform(150.0, 360.0),
            transient_rate_per_minute=rng.uniform(0.12, 0.30),
            transient_magnitude=rng.uniform(1.3, 3.0),
            transient_decay_seconds=rng.uniform(12.0, 28.0),
            load_sensitivity=rng.uniform(-7.0, -4.5),
            environment_sensitivity=rng.uniform(-4.0, -2.2),
            drift_magnitude=7.0,
            minimum=0.0,
            maximum=100.0,
        ),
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
    level: float | None = None
    noise: float = 0.0
    wander: float = 0.0
    transient: float = 0.0


class SignalGenerator:
    """Generate detector-independent, reproducible physical sensor simulations."""

    _REGIME_LOAD = {
        "idle": 0.10,
        "steady": 0.42,
        "loaded": 0.72,
        "overloaded": 0.94,
    }
    _TRANSITIONS = {
        "idle": ("steady", "steady", "loaded"),
        "steady": ("idle", "loaded", "loaded"),
        "loaded": ("steady", "overloaded", "steady"),
        "overloaded": ("loaded", "loaded", "steady"),
    }
    _SIMPLE_PARAMETERS = {
        "temperature_c": (0.003, 1.5, 60.0, 0.35),
        "vibration_rms": (0.0002, 0.10, 5.0, 0.03),
        "humidity_pct": (-0.001, 3.0, 120.0, 0.60),
    }

    def __init__(self, config: EdgeConfig) -> None:
        self.config = config
        self.profiles = profiles_for_node(config.node_number)
        self._random = {
            feature: random.Random(config.random_seed + index * 10_003)
            for index, feature in enumerate(FEATURE_NAMES)
        }
        self._states = {feature: FeatureState() for feature in FEATURE_NAMES}
        self._system_random = random.Random(config.random_seed + 91_907)
        self._correlation_random = random.Random(config.random_seed + 272_003)
        self._correlation_driver = self._correlation_random.gauss(0.0, 1.0)
        self._regime = self._system_random.choice(("idle", "steady", "loaded"))
        self._regime_seconds_remaining = self._draw_regime_duration()
        self._load = self._REGIME_LOAD[self._regime] + self._system_random.gauss(0.0, 0.04)
        self._local_environment = self._system_random.gauss(0.0, 0.30)
        self._last_elapsed_seconds: float | None = None

    @property
    def current_regime(self) -> str:
        return self._regime

    def drift_amount(self, feature: str, elapsed_seconds: float) -> float:
        if self.config.drift_kind != "mean" or not self._feature_is_affected(feature):
            return 0.0
        fraction = self._active_drift_fraction(elapsed_seconds)
        direction = 1.0 if self.config.drift_direction == "increase" else -1.0
        return direction * self.profiles[feature].drift_magnitude * fraction

    def values_at(self, elapsed_seconds: float) -> dict[str, float]:
        dt = self._elapsed_step(elapsed_seconds)
        self._update_correlation_driver(dt)
        if self.config.signal_variability == "simple":
            values = self._simple_values_at(elapsed_seconds)
        else:
            self._update_operating_state(dt)
            values = {
                feature: self._realistic_value(feature, elapsed_seconds, dt)
                for feature in FEATURE_NAMES
            }
        self._last_elapsed_seconds = elapsed_seconds
        return values

    def _feature_is_affected(self, feature: str) -> bool:
        return (
            self.config.drift_applies_to_node
            and feature in self.config.drift_features
        )

    def _active_drift_fraction(self, elapsed_seconds: float) -> float:
        return drift_fraction(
            self.config.drift_shape,
            elapsed_seconds - self.config.drift_start_seconds,
        )

    def _variance_scale(self, feature: str, elapsed_seconds: float) -> float:
        if self.config.drift_kind != "variance" or not self._feature_is_affected(feature):
            return 1.0
        target = self.config.drift_variance_multiplier
        if self.config.drift_direction == "decrease":
            target = 1.0 / target
        fraction = self._active_drift_fraction(elapsed_seconds)
        return 1.0 + fraction * (target - 1.0)

    def _correlation_loading(self, feature: str, elapsed_seconds: float) -> float:
        if self.config.drift_kind != "correlation" or not self._feature_is_affected(feature):
            return 0.0
        loading = {
            "temperature_c": 1.0,
            "vibration_rms": 1.0,
            "humidity_pct": -1.0,
        }[feature]
        if self.config.drift_direction == "decrease":
            loading *= -1.0 if feature == "vibration_rms" else 1.0
        return (
            loading
            * self.config.drift_correlation_strength
            * self._active_drift_fraction(elapsed_seconds)
        )

    def _update_correlation_driver(self, dt: float) -> None:
        rho = math.exp(-dt / 0.8)
        self._correlation_driver = (
            rho * self._correlation_driver
            + self._correlation_random.gauss(
                0.0, math.sqrt(max(1.0 - rho * rho, 0.0))
            )
        )

    def _elapsed_step(self, elapsed_seconds: float) -> float:
        if self._last_elapsed_seconds is None:
            return 1.0 / self.config.sample_rate_hz
        if elapsed_seconds < self._last_elapsed_seconds:
            raise ValueError("elapsed_seconds must be monotonic")
        return max(elapsed_seconds - self._last_elapsed_seconds, 1e-9)

    def _draw_regime_duration(self) -> float:
        # Semi-Markov dwell times avoid clock-like switching while retaining long runs.
        return min(max(self._system_random.lognormvariate(4.0, 0.48), 18.0), 180.0)

    def _update_operating_state(self, dt: float) -> None:
        self._regime_seconds_remaining -= dt
        while self._regime_seconds_remaining <= 0:
            self._regime = self._system_random.choice(self._TRANSITIONS[self._regime])
            self._regime_seconds_remaining += self._draw_regime_duration()

        target_load = self._REGIME_LOAD[self._regime]
        load_rho = math.exp(-dt / 8.0)
        load_innovation = self._system_random.gauss(
            0.0, 0.045 * math.sqrt(max(1.0 - load_rho * load_rho, 0.0))
        )
        self._load = (
            target_load
            + load_rho * (self._load - target_load)
            + load_innovation
        )
        self._load = min(max(self._load, 0.0), 1.15)

        environment_rho = math.exp(-dt / 55.0)
        self._local_environment = (
            environment_rho * self._local_environment
            + self._system_random.gauss(
                0.0,
                0.55 * math.sqrt(max(1.0 - environment_rho * environment_rho, 0.0)),
            )
        )

    def _realistic_value(self, feature: str, elapsed_seconds: float, dt: float) -> float:
        profile = self.profiles[feature]
        state = self._states[feature]
        rng = self._random[feature]
        environment = (
            0.55
            * self.config.shared_environment_strength
            * self._shared_environment(elapsed_seconds)
            + self._local_environment
        )
        target = (
            profile.baseline
            + profile.load_sensitivity * (self._load - 0.42)
            + profile.environment_sensitivity * environment
        )
        if state.level is None:
            state.level = target
        else:
            response = 1.0 - math.exp(-dt / profile.response_seconds)
            state.level += response * (target - state.level)

        noise_rho = math.exp(-dt / profile.noise_correlation_seconds)
        activity_scale = 0.65 + 0.75 * self._load
        if self._regime == "overloaded":
            activity_scale *= 1.25
        state.noise = noise_rho * state.noise + rng.gauss(
            0.0,
            profile.noise_sigma
            * activity_scale
            * math.sqrt(max(1.0 - noise_rho * noise_rho, 0.0)),
        )

        wander_rho = math.exp(-dt / profile.wander_reversion_seconds)
        state.wander = wander_rho * state.wander + rng.gauss(
            0.0,
            profile.wander_sigma
            * math.sqrt(max(1.0 - wander_rho * wander_rho, 0.0)),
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
            state.transient += (
                direction * profile.transient_magnitude * rng.lognormvariate(-0.05, 0.38)
            )

        noise = state.noise
        correlation_loading = self._correlation_loading(feature, elapsed_seconds)
        if correlation_loading:
            noise_scale = profile.noise_sigma * activity_scale
            noise = (
                math.sqrt(max(1.0 - correlation_loading**2, 0.0)) * noise
                + correlation_loading * noise_scale * self._correlation_driver
            )
        residual = (noise + state.wander + state.transient) * self._variance_scale(
            feature, elapsed_seconds
        )
        value = (
            state.level
            + residual
            + self.drift_amount(feature, elapsed_seconds)
        )
        return round(min(max(value, profile.minimum), profile.maximum), 6)

    def _shared_environment(self, elapsed_seconds: float) -> float:
        # Smooth deterministic random fields give separate containers the same weather
        # forcing without introducing a periodic waveform or requiring coordination.
        slow = self._interpolated_noise(elapsed_seconds, 180.0, "environment-slow")
        medium = self._interpolated_noise(elapsed_seconds, 37.0, "environment-medium")
        return 0.72 * slow + 0.28 * medium

    def _interpolated_noise(self, elapsed_seconds: float, interval: float, salt: str) -> float:
        position = elapsed_seconds / interval
        left = math.floor(position)
        fraction = position - left
        smooth_fraction = fraction * fraction * (3.0 - 2.0 * fraction)
        left_value = self._hashed_normal(left, salt)
        right_value = self._hashed_normal(left + 1, salt)
        return left_value + smooth_fraction * (right_value - left_value)

    def _hashed_normal(self, index: int, salt: str) -> float:
        digest = hashlib.sha256(
            f"{self.config.shared_random_seed}:{salt}:{index}".encode("utf-8")
        ).digest()
        scale = 2**64
        first = (int.from_bytes(digest[:8], "big") + 0.5) / scale
        second = (int.from_bytes(digest[8:16], "big") + 0.5) / scale
        return math.sqrt(-2.0 * math.log(first)) * math.cos(2.0 * math.pi * second)

    def _simple_values_at(self, elapsed_seconds: float) -> dict[str, float]:
        values: dict[str, float] = {}
        for feature in FEATURE_NAMES:
            profile = self.profiles[feature]
            trend, amplitude, period, noise_sigma = self._SIMPLE_PARAMETERS[feature]
            independent_noise = self._random[feature].gauss(0.0, noise_sigma)
            correlation_loading = self._correlation_loading(feature, elapsed_seconds)
            if correlation_loading:
                independent_noise = (
                    math.sqrt(max(1.0 - correlation_loading**2, 0.0))
                    * independent_noise
                    + correlation_loading * noise_sigma * self._correlation_driver
                )
            independent_noise *= self._variance_scale(feature, elapsed_seconds)
            value = (
                profile.baseline
                + trend * elapsed_seconds
                + amplitude * math.sin(2.0 * math.pi * elapsed_seconds / period)
                + independent_noise
                + self.drift_amount(feature, elapsed_seconds)
            )
            values[feature] = round(min(max(value, profile.minimum), profile.maximum), 6)
        return values

    def target_drift_magnitudes(self) -> dict[str, float]:
        if self.config.drift_kind == "variance":
            target = self.config.drift_variance_multiplier
            if self.config.drift_direction == "decrease":
                target = 1.0 / target
            return {feature: target for feature in self.config.drift_features}
        if self.config.drift_kind == "correlation":
            return {
                feature: abs(self.config.drift_correlation_strength)
                for feature in self.config.drift_features
            }
        return {
            feature: self.profiles[feature].drift_magnitude
            for feature in self.config.drift_features
        }
