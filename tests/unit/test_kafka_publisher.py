import json
import unittest

from apps.edge_node.kafka_publisher import KafkaPublisher


class FakeMessage:
    def topic(self) -> str:
        return "sensor.telemetry"

    def partition(self) -> int:
        return 2

    def offset(self) -> int:
        return 10


class FakeProducer:
    def __init__(self, delivery_error=None, remaining=0, buffer_once=False) -> None:
        self.delivery_error = delivery_error
        self.remaining = remaining
        self.buffer_once = buffer_once
        self.produced: list[dict] = []
        self.poll_calls: list[float] = []
        self.flush_calls: list[float] = []

    def produce(self, **kwargs) -> None:
        if self.buffer_once:
            self.buffer_once = False
            raise BufferError("queue full")
        self.produced.append(kwargs)
        kwargs["on_delivery"](self.delivery_error, FakeMessage())

    def poll(self, timeout: float) -> int:
        self.poll_calls.append(timeout)
        return 0

    def flush(self, timeout: float) -> int:
        self.flush_calls.append(timeout)
        return self.remaining


class KafkaPublisherTests(unittest.TestCase):
    def test_publishes_only_event_value_with_key_headers_and_topic_mapping(self) -> None:
        producer = FakeProducer()
        publisher = KafkaPublisher(
            producer,
            topic_mapping={"sensor.telemetry": "custom.telemetry"},
        )
        event = {
            "schema_version": "1.0.0",
            "event_type": "telemetry",
            "node_id": "node_1",
        }

        publisher.publish("sensor.telemetry", "node_1", event)

        produced = producer.produced[0]
        self.assertEqual(produced["topic"], "custom.telemetry")
        self.assertEqual(produced["key"], b"node_1")
        self.assertEqual(json.loads(produced["value"]), event)
        self.assertIn(("schema-version", b"1.0.0"), produced["headers"])
        self.assertEqual(publisher.delivery_successes, 1)

    def test_full_queue_is_polled_and_retried(self) -> None:
        producer = FakeProducer(buffer_once=True)
        publisher = KafkaPublisher(producer)

        publisher.publish(
            "drift.edge.v2",
            "node_1",
            {"schema_version": "2.0.0", "event_type": "edge_detection_batch"},
        )

        self.assertEqual(len(producer.produced), 1)
        self.assertIn(1.0, producer.poll_calls)

    def test_close_reports_undelivered_messages(self) -> None:
        publisher = KafkaPublisher(FakeProducer(remaining=2))

        with self.assertRaisesRegex(RuntimeError, "2 Kafka messages"):
            publisher.close()

    def test_close_reports_delivery_callback_failure(self) -> None:
        producer = FakeProducer(delivery_error="broker rejected record")
        publisher = KafkaPublisher(producer)
        publisher.publish(
            "drift.edge.v2",
            "node_1",
            {"schema_version": "2.0.0", "event_type": "edge_detection_batch"},
        )

        with self.assertRaisesRegex(RuntimeError, "broker rejected record"):
            publisher.close()
