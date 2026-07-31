from __future__ import annotations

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


def profiles_for_node(node_number: int) -> dict[str, FeatureProfile]:
    """Return heterogeneous but plausible operating characteristics for one node."""
    offset = node_number - 1
    return {
        "temperature_c": FeatureProfile(
            baseline=20.0 + 5.0 * offset,
            trend_per_second=0.003,
            seasonal_amplitude=1.5,
            seasonal_period_seconds=60.0,
            noise_sigma=0.35,
            drift_magnitude=5.0,
            minimum=-50.0,
            maximum=150.0,
        ),
        "vibration_rms": FeatureProfile(
            baseline=0.40 + 0.15 * offset,
            trend_per_second=0.0002,
            seasonal_amplitude=0.10,
            seasonal_period_seconds=5.0,
            noise_sigma=0.03,
            drift_magnitude=0.50,
            minimum=0.0,
            maximum=100.0,
        ),
        "humidity_pct": FeatureProfile(
            baseline=45.0 + 4.0 * offset,
            trend_per_second=-0.001,
            seasonal_amplitude=3.0,
            seasonal_period_seconds=120.0,
            noise_sigma=0.60,
            drift_magnitude=8.0,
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


class SignalGenerator:
    """Generate deterministic multivariate signals for one configured node."""

    def __init__(self, config: EdgeConfig) -> None:
        self.config = config
        self.profiles = profiles_for_node(config.node_number)
        self._random = {
            feature: random.Random(config.random_seed + index * 10_003)
            for index, feature in enumerate(FEATURE_NAMES)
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
        values: dict[str, float] = {}
        for feature in FEATURE_NAMES:
            profile = self.profiles[feature]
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
        direction = 1.0 if self.config.drift_direction == "increase" else -1.0
        return {
            feature: abs(direction * self.profiles[feature].drift_magnitude)
            for feature in self.config.drift_features
        }
