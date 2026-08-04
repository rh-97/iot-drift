from __future__ import annotations

import os
from dataclasses import dataclass


@dataclass(frozen=True)
class StorageConfig:
    bootstrap_servers: str
    database_url: str
    topics: tuple[str, ...]
    consumer_group: str = "iot-storage-writer-v1"
    batch_size: int = 500
    health_file: str = "/tmp/storage-writer-health"

    @classmethod
    def from_environment(cls) -> "StorageConfig":
        topics = (
            os.getenv("KAFKA_TELEMETRY_TOPIC", "sensor.telemetry"),
            os.getenv("KAFKA_EDGE_DRIFT_TOPIC", "drift.edge.v2"),
            os.getenv("KAFKA_CENTRAL_DRIFT_TOPIC", "drift.central"),
            os.getenv("KAFKA_GROUND_TRUTH_TOPIC", "experiment.ground_truth"),
            os.getenv("KAFKA_DLQ_TOPIC", "pipeline.dlq"),
        )
        config = cls(
            bootstrap_servers=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092"),
            database_url=os.environ["DATABASE_URL"],
            topics=topics,
            consumer_group=os.getenv("STORAGE_CONSUMER_GROUP", "iot-storage-writer-v1"),
            batch_size=int(os.getenv("STORAGE_BATCH_SIZE", "500")),
            health_file=os.getenv("STORAGE_HEALTH_FILE", "/tmp/storage-writer-health"),
        )
        if config.batch_size < 1:
            raise ValueError("STORAGE_BATCH_SIZE must be positive")
        return config
