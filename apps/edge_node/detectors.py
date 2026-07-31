from __future__ import annotations

import math
from dataclasses import dataclass
from typing import Any

from river.drift import ADWIN, KSWIN, PageHinkley

from .config import EdgeConfig, FEATURE_NAMES


def create_detector(name: str, seed: int) -> Any:
    """Create one unchanged River detector using transparent baseline parameters."""
    if name == "adwin":
        return ADWIN(delta=0.05)
    if name == "page_hinkley":
        return PageHinkley(
            min_instances=30,
            delta=0.005,
            threshold=50.0,
            alpha=0.9999,
        )
    if name == "kswin":
        return KSWIN(alpha=0.005, window_size=100, stat_size=30, seed=seed)
    raise ValueError(f"unsupported detector: {name}")


@dataclass(frozen=True)
class DetectionResult:
    drift_detected: bool
    score: float | None
    baseline_estimate: float


class FeatureDetector:
    """Add a stable result shape around a River detector without changing its model."""

    def __init__(self, model: Any) -> None:
        self.model = model
        self.count = 0
        self.running_mean = 0.0

    def update(self, value: float) -> DetectionResult:
        self.count += 1
        self.running_mean += (value - self.running_mean) / self.count
        self.model.update(value)

        raw_score = getattr(self.model, "estimation", None)
        score = float(raw_score) if isinstance(raw_score, (int, float)) else None
        if score is not None and not math.isfinite(score):
            score = None

        return DetectionResult(
            drift_detected=bool(self.model.drift_detected),
            score=score,
            baseline_estimate=self.running_mean,
        )


class DetectorBank:
    """Own one independent local detector for each streamed feature."""

    def __init__(self, config: EdgeConfig) -> None:
        self.detectors = {
            feature: FeatureDetector(
                create_detector(config.detector_name, config.random_seed + index)
            )
            for index, feature in enumerate(FEATURE_NAMES)
        }

    def update(self, feature: str, value: float) -> DetectionResult:
        return self.detectors[feature].update(value)
