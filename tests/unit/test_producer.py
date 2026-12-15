import json
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError, KafkaException

from src.common.validation import EventValidationError
from src.ingestion import producer

TIMESTAMP = "2026-12-15T17:00:00Z"

PAYLOADS = {
    "chat.signal": {
        "intent": "TECHNICAL_ISSUE",
        "topic": "AUDIO",
        "confidence": 0.95,
        "model_version": "test-v1",
    },
    "stream.snapshot": {
        "status": "ONLINE",
        "category_id": "5001",
        "viewer_count": 1500,
        "started_at": TIMESTAMP,
    },
    "source.health": {
        "gap_id": "test-gap",
        "source_session_id": "test-session",
        "transport": "EVENTSUB",
        "status": "GAP_OPEN",
        "reason": "CONNECTION_LOST",
        "gap_start": TIMESTAMP,
        "gap_end": None,
    },
    "dead.letter": {
        "component": "INGESTION",
        "error_code": "INVALID_SCHEMA",
        "original_event_id": "original-event",
        "original_event_type": "chat.signal",
        "retry_count": 0,
    },
}


def make_event(
    event_type: str = "chat.signal",
) -> dict[str, Any]:
    return {
        "schema_version": 1,
        "event_id": "test-event-id",
        "event_type": event_type,
        "event_time": TIMESTAMP,
        "ingested_at": TIMESTAMP,
        "source": "synthetic",
        "channel_id": "1001",
        "stream_id": "9001",
        "payload": PAYLOADS[event_type].copy(),
    }


@pytest.fixture
def native_producer(
    monkeypatch: pytest.MonkeyPatch,
) -> Mock:
    native = Mock()
    native.poll.return_value = 0
    native.flush.return_value = 0

    monkeypatch.setattr(
        producer,
        "Producer",
        Mock(return_value=native),
    )

    return native


@pytest.fixture
def client(native_producer: Mock) -> producer.KafkaProducer:
    return producer.KafkaProducer()


def test_producer_configuration() -> None:
    config = producer.producer_config()

    assert config["bootstrap.servers"] == "kafka:9092"
    assert config["enable.idempotence"] is True
    assert config["acks"] == "all"
    assert config["max.in.flight.requests.per.connection"] == 5
    assert config["compression.type"] == "lz4"
    assert config["linger.ms"] == 10
    assert config["message.timeout.ms"] == 30000
    assert config["queue.buffering.max.messages"] == 10000
    assert config["queue.buffering.max.kbytes"] == 16384
    assert config["allow.auto.create.topics"] is False


@pytest.mark.parametrize(
    ("event_type", "expected_topic", "expected_key"),
    [
        (
            "chat.signal",
            "creator.chat.signals.v1",
            b"1001",
        ),
        (
            "stream.snapshot",
            "creator.stream.snapshots.v1",
            b"1001",
        ),
        (
            "source.health",
            "creator.source.health.v1",
            b"test-session",
        ),
        (
            "dead.letter",
            "creator.dlq.v1",
            b"1001",
        ),
    ],
)
def test_event_serialization(
    event_type: str,
    expected_topic: str,
    expected_key: bytes,
) -> None:
    event = make_event(event_type)

    if event_type == "source.health":
        event["channel_id"] = None
        event["stream_id"] = None

    topic, key, value = producer.serialize_event(event)

    assert topic == expected_topic
    assert key == expected_key
    assert isinstance(value, bytes)
    assert json.loads(value.decode("utf-8")) == event


def test_partition_key_fallback() -> None:
    event = make_event("dead.letter")
    event["channel_id"] = None
    event["stream_id"] = None

    _, key, _ = producer.serialize_event(event)

    assert key == b"test-event-id"


def test_invalid_event_not_published(
    client: producer.KafkaProducer,
    native_producer: Mock,
) -> None:
    event = make_event()
    event["payload"]["raw_message"] = "Forbidden content"

    with pytest.raises(EventValidationError):
        client.publish(event)

    native_producer.produce.assert_not_called()

    assert client.enqueued_count == 0


def test_publish_enqueues_message(
    client: producer.KafkaProducer,
    native_producer: Mock,
) -> None:
    event = make_event()

    client.publish(event)

    native_producer.produce.assert_called_once()

    kwargs = native_producer.produce.call_args.kwargs

    assert kwargs["topic"] == "creator.chat.signals.v1"
    assert kwargs["key"] == b"1001"
    assert json.loads(kwargs["value"]) == event
    assert callable(kwargs["on_delivery"])

    assert client.enqueued_count == 1
    assert client.delivered_count == 0
    assert client.failed_count == 0
    assert native_producer.poll.call_count == 2

    native_producer.flush.assert_not_called()


def test_successful_delivery(
    client: producer.KafkaProducer,
    native_producer: Mock,
) -> None:
    client.publish(make_event())

    callback = native_producer.produce.call_args.kwargs["on_delivery"]

    callback(None, Mock())
    client.poll()

    assert client.enqueued_count == 1
    assert client.delivered_count == 1
    assert client.failed_count == 0


def test_failed_delivery(
    client: producer.KafkaProducer,
    native_producer: Mock,
) -> None:
    client.publish(make_event())

    callback = native_producer.produce.call_args.kwargs["on_delivery"]

    callback(
        KafkaError(KafkaError._MSG_TIMED_OUT),
        Mock(),
    )

    assert client.delivered_count == 0
    assert client.failed_count == 1

    with pytest.raises(producer.DeliveryError):
        client.poll()

    with pytest.raises(producer.DeliveryError):
        client.publish(make_event())

    native_producer.produce.assert_called_once()


def test_queue_full_then_recovered(
    client: producer.KafkaProducer,
    native_producer: Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    native_producer.produce.side_effect = [
        BufferError(),
        None,
    ]

    monkeypatch.setattr(
        producer,
        "time",
        SimpleNamespace(monotonic=Mock(side_effect=[100.0, 100.1])),
    )

    client.publish(make_event())

    assert native_producer.produce.call_count == 2
    assert client.enqueued_count == 1

    native_producer.poll.assert_any_call(producer.QUEUE_POLL_INTERVAL)


def test_backpressure_timeout(
    client: producer.KafkaProducer,
    native_producer: Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    native_producer.produce.side_effect = BufferError()

    monkeypatch.setattr(
        producer,
        "time",
        SimpleNamespace(monotonic=Mock(side_effect=[100.0, 101.1])),
    )

    with pytest.raises(producer.ProducerBackpressure):
        client.publish(make_event())

    assert client.enqueued_count == 0
    native_producer.produce.assert_called_once()


@pytest.mark.parametrize(
    "operation",
    ["produce", "poll", "flush"],
)
def test_kafka_exception(
    client: producer.KafkaProducer,
    native_producer: Mock,
    operation: str,
) -> None:
    getattr(native_producer, operation).side_effect = KafkaException(
        KafkaError(KafkaError._TIMED_OUT)
    )

    with pytest.raises(producer.ProducerError):
        if operation == "produce":
            client.publish(make_event())
        elif operation == "poll":
            client.poll()
        else:
            client.flush()


def test_successful_flush(
    client: producer.KafkaProducer,
    native_producer: Mock,
) -> None:
    client.flush()

    native_producer.flush.assert_called_once_with(producer.FLUSH_TIMEOUT)


def test_flush_with_pending_messages(
    client: producer.KafkaProducer,
    native_producer: Mock,
) -> None:
    native_producer.flush.return_value = 3

    with pytest.raises(
        producer.DeliveryError,
        match="Kafka messages pending: 3",
    ):
        client.flush()
