from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any

from .config import StorageConfig
from .records import database_records


LOGGER = logging.getLogger(__name__)


class StorageWriter:
    def __init__(self, config: StorageConfig, consumer: Any, connection: Any, json_adapter: Any) -> None:
        self.config = config
        self.consumer = consumer
        self.connection = connection
        self.json_adapter = json_adapter

    def process_batch(self, timeout_seconds: float = 1.0) -> int:
        messages = self.consumer.consume(
            num_messages=self.config.batch_size,
            timeout=timeout_seconds,
        )
        stored = 0
        with self.connection.transaction():
            with self.connection.cursor() as cursor:
                for message in messages:
                    if message.error():
                        LOGGER.warning("Kafka storage consume error: %s", message.error())
                        continue
                    try:
                        event = json.loads(message.value())
                        records = database_records(event, self.json_adapter)
                        for record in records:
                            cursor.execute(record.statement, record.parameters)
                        stored += len(records)
                    except (KeyError, TypeError, ValueError, json.JSONDecodeError) as error:
                        LOGGER.warning(
                            "Skipping invalid storage input topic=%s partition=%s offset=%s error=%s",
                            message.topic(), message.partition(), message.offset(), error,
                        )
        if messages:
            self.consumer.commit(asynchronous=False)
        Path(self.config.health_file).touch()
        return stored

    def run(self) -> None:
        self.consumer.subscribe(list(self.config.topics))
        LOGGER.info("storage writer started topics=%s", ",".join(self.config.topics))
        try:
            while True:
                stored = self.process_batch()
                if stored:
                    LOGGER.info("storage batch committed records=%s", stored)
        except KeyboardInterrupt:
            LOGGER.info("storage writer interrupted")
        finally:
            self.consumer.close()
            self.connection.close()
