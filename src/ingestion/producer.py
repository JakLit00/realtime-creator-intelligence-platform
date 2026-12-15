import json
import time
from typing import Any

from confluent_kafka import (
    KafkaError,
    KafkaException,
    Message,
    Producer,
)

from src.common.validation import validate_event

BOOTSTRAP_SERVERS = "kafka:9092"

QUEUE_WAIT_TIMEOUT = 1.0
QUEUE_POLL_INTERVAL = 0.1
FLUSH_TIMEOUT = 35.0

EVENT_TOPICS = {
    "chat.signal": "creator.chat.signals.v1",
    "stream.snapshot": "creator.stream.snapshots.v1",
    "source.health": "creator.source.health.v1",
    "dead.letter": "creator.dlq.v1",
}


class ProducerError(RuntimeError):
    pass


class ProducerBackpressure(ProducerError):
    pass


class DeliveryError(ProducerError):
    pass


def producer_config(
    bootstrap_servers: str = BOOTSTRAP_SERVERS,
) -> dict[str, Any]:
    return {
        "bootstrap.servers": bootstrap_servers,
        "client.id": "creator-ingestion",
        "enable.idempotence": True,
        "acks": "all",
        "max.in.flight.requests.per.connection": 5,
        "compression.type": "lz4",
        "linger.ms": 10,
        "message.timeout.ms": 30000,
        "queue.buffering.max.messages": 10000,
        "queue.buffering.max.kbytes": 16384,
        "allow.auto.create.topics": False,
    }


def serialize_event(
    event: dict[str, Any],
) -> tuple[str, bytes, bytes]:
    validate_event(event)

    event_type = event["event_type"]
    topic = EVENT_TOPICS[event_type]

    if event_type == "source.health":
        partition_key = event["payload"]["source_session_id"]
    else:
        partition_key = event["channel_id"] or event["event_id"]

    value = json.dumps(
        event,
        ensure_ascii=False,
        allow_nan=False,
        separators=(",", ":"),
    ).encode("utf-8")

    return topic, partition_key.encode("utf-8"), value


class KafkaProducer:
    def __init__(
        self,
        bootstrap_servers: str = BOOTSTRAP_SERVERS,
    ) -> None:
        self._producer = Producer(producer_config(bootstrap_servers))

        self._enqueued = 0
        self._delivered = 0
        self._failed = 0

    @property
    def enqueued_count(self) -> int:
        return self._enqueued

    @property
    def delivered_count(self) -> int:
        return self._delivered

    @property
    def failed_count(self) -> int:
        return self._failed

    def _on_delivery(
        self,
        error: KafkaError | None,
        message: Message,
    ) -> None:
        if error is not None:
            self._failed += 1
        else:
            self._delivered += 1

    def _check_delivery(self) -> None:
        if self._failed:
            raise DeliveryError(f"Kafka delivery failures: {self._failed}.")

    def poll(self, timeout: float = 0.0) -> None:
        try:
            self._producer.poll(timeout)
        except KafkaException:
            raise ProducerError("Kafka producer polling failed.") from None

        self._check_delivery()

    def publish(self, event: dict[str, Any]) -> None:
        self.poll()

        topic, key, value = serialize_event(event)

        deadline = time.monotonic() + QUEUE_WAIT_TIMEOUT

        while True:
            try:
                self._producer.produce(
                    topic=topic,
                    key=key,
                    value=value,
                    on_delivery=self._on_delivery,
                )

                self._enqueued += 1
                break

            except BufferError:
                remaining = deadline - time.monotonic()

                if remaining <= 0:
                    raise ProducerBackpressure("Kafka producer queue is full.") from None

                self.poll(min(QUEUE_POLL_INTERVAL, remaining))

            except KafkaException:
                raise ProducerError("Kafka message enqueue failed.") from None

        self.poll()

    def flush(
        self,
        timeout: float = FLUSH_TIMEOUT,
    ) -> None:
        try:
            remaining = self._producer.flush(timeout)
        except KafkaException:
            raise ProducerError("Kafka producer flush failed.") from None

        if remaining:
            raise DeliveryError(f"Kafka messages pending: {remaining}.")

        self._check_delivery()
