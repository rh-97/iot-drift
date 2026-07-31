from __future__ import annotations

import json
import logging
from typing import Any, Protocol


LOGGER = logging.getLogger(__name__)


class ProducerClient(Protocol):
    def produce(self, **kwargs: Any) -> None: ...

    def poll(self, timeout: float) -> int: ...

    def flush(self, timeout: float) -> int: ...


class KafkaPublisher:
    """Reliable asynchronous Kafka publisher behind the edge publisher boundary."""

    def __init__(
        self,
        producer: ProducerClient,
        topic_mapping: dict[str, str] | None = None,
        flush_timeout_seconds: float = 15.0,
    ) -> None:
        self._producer = producer
        self._topic_mapping = topic_mapping or {}
        self._flush_timeout_seconds = flush_timeout_seconds
        self.delivery_successes = 0
        self.delivery_failures = 0
        self._last_delivery_error: str | None = None

    @classmethod
    def from_settings(
        cls,
        bootstrap_servers: str,
        client_id: str,
        topic_mapping: dict[str, str] | None = None,
    ) -> "KafkaPublisher":
        from confluent_kafka import Producer

        producer = Producer(
            {
                "bootstrap.servers": bootstrap_servers,
                "client.id": client_id,
                "acks": "all",
                "enable.idempotence": True,
                "compression.type": "lz4",
                "linger.ms": 20,
                "message.timeout.ms": 30_000,
            }
        )
        return cls(producer, topic_mapping)

    def publish(self, topic: str, key: str, value: dict[str, Any]) -> None:
        destination = self._topic_mapping.get(topic, topic)
        payload = json.dumps(
            value,
            allow_nan=False,
            separators=(",", ":"),
        ).encode("utf-8")
        headers = [
            ("content-type", b"application/json"),
            ("schema-version", value["schema_version"].encode("utf-8")),
            ("event-type", value["event_type"].encode("utf-8")),
        ]

        for attempt in range(3):
            try:
                self._producer.produce(
                    topic=destination,
                    key=key.encode("utf-8"),
                    value=payload,
                    headers=headers,
                    on_delivery=self._on_delivery,
                )
                self._producer.poll(0)
                return
            except BufferError:
                if attempt == 2:
                    raise
                self._producer.poll(1.0)

    def close(self) -> None:
        remaining = self._producer.flush(self._flush_timeout_seconds)
        if remaining:
            raise RuntimeError(f"{remaining} Kafka messages were not delivered before shutdown")
        if self.delivery_failures:
            raise RuntimeError(
                f"Kafka delivery failed {self.delivery_failures} time(s): "
                f"{self._last_delivery_error}"
            )
        LOGGER.info("Kafka publisher flushed delivered=%s", self.delivery_successes)

    def _on_delivery(self, error: Any, message: Any) -> None:
        if error is not None:
            self.delivery_failures += 1
            self._last_delivery_error = str(error)
            LOGGER.error("Kafka delivery failed: %s", error)
            return
        self.delivery_successes += 1
        LOGGER.debug(
            "Kafka delivery topic=%s partition=%s offset=%s",
            message.topic(),
            message.partition(),
            message.offset(),
        )
