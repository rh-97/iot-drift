from __future__ import annotations

import logging

from .config import StorageConfig
from .service import StorageWriter


def main() -> None:
    from confluent_kafka import Consumer
    from psycopg import connect
    from psycopg.types.json import Jsonb

    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    config = StorageConfig.from_environment()
    consumer = Consumer(
        {
            "bootstrap.servers": config.bootstrap_servers,
            "group.id": config.consumer_group,
            "auto.offset.reset": "earliest",
            "enable.auto.commit": False,
            "isolation.level": "read_committed",
            "client.id": "iot-storage-writer",
        }
    )
    connection = connect(config.database_url)
    StorageWriter(config, consumer, connection, Jsonb).run()


if __name__ == "__main__":
    main()
