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
    expected_nodes: int = 4
    window_seconds: int = 10
    watermark_seconds: int = 10
    minimum_node_ratio: float = 0.75
    global_node_ratio: float = 0.75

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
            expected_nodes=int(os.getenv("EXPECTED_NODES", "4")),
            window_seconds=int(os.getenv("CENTRAL_WINDOW_SECONDS", "10")),
            watermark_seconds=int(os.getenv("CENTRAL_WATERMARK_SECONDS", "10")),
            minimum_node_ratio=float(os.getenv("CENTRAL_MINIMUM_NODE_RATIO", "0.75")),
            global_node_ratio=float(os.getenv("CENTRAL_GLOBAL_NODE_RATIO", "0.75")),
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
