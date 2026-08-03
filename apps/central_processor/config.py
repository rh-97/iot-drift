from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class CentralConfig:
    bootstrap_servers: str = "localhost:9092"
    telemetry_topic: str = "sensor.telemetry"
    edge_drift_topic: str = "drift.edge"
    central_drift_topic: str = "drift.central"
    dlq_topic: str = "pipeline.dlq"
    checkpoint_root: str = "/tmp/iot-drift-central-checkpoints"
    health_file: str = "/tmp/central-processor-health"
    expected_nodes: int = 4
    window_seconds: int = 10
    watermark_seconds: int = 10
    minimum_node_ratio: float = 0.75
    global_node_ratio: float = 0.75
    temperature_shift_threshold: float = 2.5
    vibration_shift_threshold: float = 0.25
    humidity_shift_threshold: float = 4.0

    @classmethod
    def from_environment(cls) -> "CentralConfig":
        config = cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            telemetry_topic=os.getenv("KAFKA_TELEMETRY_TOPIC", "sensor.telemetry"),
            edge_drift_topic=os.getenv("KAFKA_EDGE_DRIFT_TOPIC", "drift.edge"),
            central_drift_topic=os.getenv("KAFKA_CENTRAL_DRIFT_TOPIC", "drift.central"),
            dlq_topic=os.getenv("KAFKA_DLQ_TOPIC", "pipeline.dlq"),
            checkpoint_root=os.getenv(
                "CENTRAL_CHECKPOINT_ROOT", "/tmp/iot-drift-central-checkpoints"
            ),
            health_file=os.getenv(
                "CENTRAL_HEALTH_FILE", "/tmp/central-processor-health"
            ),
            expected_nodes=int(os.getenv("EXPECTED_NODES", "4")),
            window_seconds=int(os.getenv("CENTRAL_WINDOW_SECONDS", "10")),
            watermark_seconds=int(os.getenv("CENTRAL_WATERMARK_SECONDS", "10")),
            minimum_node_ratio=float(os.getenv("CENTRAL_MINIMUM_NODE_RATIO", "0.75")),
            global_node_ratio=float(os.getenv("CENTRAL_GLOBAL_NODE_RATIO", "0.75")),
            temperature_shift_threshold=float(
                os.getenv("CENTRAL_TEMPERATURE_SHIFT_THRESHOLD", "2.5")
            ),
            vibration_shift_threshold=float(
                os.getenv("CENTRAL_VIBRATION_SHIFT_THRESHOLD", "0.25")
            ),
            humidity_shift_threshold=float(
                os.getenv("CENTRAL_HUMIDITY_SHIFT_THRESHOLD", "4.0")
            ),
        )
        config.validate()
        return config

    def validate(self) -> None:
        if self.expected_nodes < 1:
            raise ValueError("EXPECTED_NODES must be at least 1")
        if self.window_seconds < 1 or self.watermark_seconds < 1:
            raise ValueError("central window and watermark must be positive")
        for name, value in (
            ("CENTRAL_MINIMUM_NODE_RATIO", self.minimum_node_ratio),
            ("CENTRAL_GLOBAL_NODE_RATIO", self.global_node_ratio),
        ):
            if not 0 < value <= 1:
                raise ValueError(f"{name} must be greater than 0 and at most 1")
        if any(value <= 0 for value in self.shift_thresholds.values()):
            raise ValueError("central feature shift thresholds must be positive")

    @property
    def shift_thresholds(self) -> dict[str, float]:
        return {
            "temperature_c": self.temperature_shift_threshold,
            "vibration_rms": self.vibration_shift_threshold,
            "humidity_pct": self.humidity_shift_threshold,
        }
