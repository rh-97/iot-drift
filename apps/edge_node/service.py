from __future__ import annotations

import logging
import time
from datetime import datetime
from pathlib import Path
from typing import Protocol

from .config import EdgeConfig, FEATURE_NAMES
from .detectors import DetectionResult, DetectorBank
from .events import (
    edge_detection_batch_event,
    edge_detection_decision,
    ground_truth_event,
    telemetry_event,
    utc_now,
)
from .publishers import EDGE_DRIFT_TOPIC, GROUND_TRUTH_TOPIC, TELEMETRY_TOPIC
from .signals import SignalGenerator
from .vae import OnlineVaeDetector


LOGGER = logging.getLogger(__name__)


class Publisher(Protocol):
    def publish(self, topic: str, key: str, value: dict) -> None: ...

    def close(self) -> None: ...


class EdgeNodeService:
    """Generate telemetry and make local feature-level decisions for one node."""

    def __init__(self, config: EdgeConfig, publisher: Publisher) -> None:
        self.config = config
        self.publisher = publisher
        self.signals = SignalGenerator(config)
        self.detectors = None if config.detector_name == "vae" else DetectorBank(config)
        self.vae = OnlineVaeDetector(config) if config.detector_name == "vae" else None
        self.sequence = 0
        self._ground_truth_published = False

    def process_sample(self, elapsed_seconds: float, event_time: datetime) -> None:
        """Process one sampling instant; separated from scheduling for testability."""
        if self._ground_truth_is_due(elapsed_seconds):
            self._publish_ground_truth(event_time)

        features = self.signals.values_at(elapsed_seconds)
        telemetry = telemetry_event(
            self.config,
            event_time,
            self.sequence,
            features,
        )
        self.publisher.publish(TELEMETRY_TOPIC, self.config.node_id, telemetry)

        decisions = []
        vae_result = self.vae.update(features) if self.vae is not None else None
        for feature in FEATURE_NAMES:
            if vae_result is None:
                assert self.detectors is not None
                result = self.detectors.update(feature, features[feature])
            else:
                result = DetectionResult(
                    drift_detected=vae_result.drift_detected[feature],
                    score=vae_result.feature_reconstruction_errors[feature],
                    baseline_estimate=vae_result.reconstructed_values[feature],
                )
            delay = self._detection_delay_ms(result.drift_detected, elapsed_seconds)
            decisions.append(
                edge_detection_decision(
                    config=self.config,
                    feature=feature,
                    observed_value=features[feature],
                    result=result,
                    detection_delay_ms=delay,
                )
            )
        batch = edge_detection_batch_event(
            config=self.config,
            event_time=event_time,
            source_event_id=telemetry["event_id"],
            sequence=self.sequence,
            decisions=decisions,
            neural_context=(
                self.vae.context(vae_result)
                if self.vae is not None and vae_result is not None
                else None
            ),
        )
        self.publisher.publish(EDGE_DRIFT_TOPIC, self.config.node_id, batch)

        self.sequence += 1
        self._write_health_file()

    def run(self) -> None:
        interval = 1.0 / self.config.sample_rate_hz
        started = time.monotonic()
        next_sample = started
        LOGGER.info(
            "edge node started node=%s experiment=%s detector=%s scenario=%s rate_hz=%s",
            self.config.node_id,
            self.config.experiment_id,
            self.config.detector_name,
            self.config.scenario,
            self.config.sample_rate_hz,
        )

        try:
            while True:
                now = time.monotonic()
                elapsed = now - started
                if self.config.duration_seconds and elapsed >= self.config.duration_seconds:
                    break
                if now < next_sample:
                    time.sleep(next_sample - now)
                    continue

                self.process_sample(elapsed, utc_now())
                next_sample += interval
                if next_sample < time.monotonic() - interval:
                    next_sample = time.monotonic()
        except KeyboardInterrupt:
            LOGGER.info("edge node interrupted node=%s", self.config.node_id)
        finally:
            self.publisher.close()
            LOGGER.info(
                "edge node stopped node=%s samples=%s",
                self.config.node_id,
                self.sequence,
            )

    def _ground_truth_is_due(self, elapsed_seconds: float) -> bool:
        if self._ground_truth_published or not self.config.drift_applies_to_node:
            return False
        if elapsed_seconds < self.config.drift_start_seconds:
            return False
        # Shared scenarios affect several nodes, but only node_1 declares their one
        # evaluation event. This avoids duplicate truth records in Compose.
        return self.config.scenario not in ("global", "mixed") or self.config.node_id == "node_1"

    def _publish_ground_truth(self, event_time: datetime) -> None:
        event = ground_truth_event(
            self.config,
            event_time,
            list(self.config.affected_node_ids),
            self.signals.target_drift_magnitudes(),
        )
        self.publisher.publish(
            GROUND_TRUTH_TOPIC,
            self.config.experiment_id,
            event,
        )
        self._ground_truth_published = True

    def _detection_delay_ms(
        self,
        drift_detected: bool,
        elapsed_seconds: float,
    ) -> float | None:
        if not drift_detected or not self.config.drift_applies_to_node:
            return None
        if elapsed_seconds < self.config.drift_start_seconds:
            return None
        return round((elapsed_seconds - self.config.drift_start_seconds) * 1000.0, 3)

    def _write_health_file(self) -> None:
        if self.config.health_file is None:
            return
        Path(self.config.health_file).write_text(
            f"{self.config.node_id} {self.sequence}\n",
            encoding="utf-8",
        )
