from types import SimpleNamespace
from unittest.mock import Mock

import pytest
from confluent_kafka import KafkaError

from src.ingestion import producer
from src.ingestion.metrics import INGESTION_REGISTRY

TIMESTAMP = "2026-12-15T17:00:00Z"


def make_event() -> dict:
    return {
        "schema_version": 1,
        "event_id": "test-event-id",
        "event_type": "chat.signal",
        "event_time": TIMESTAMP,
        "ingested_at": TIMESTAMP,
        "source": "synthetic",
        "channel_id": "1001",
        "stream_id": "9001",
        "payload": {
            "intent": "TECHNICAL_ISSUE",
            "topic": "AUDIO",
            "confidence": 0.95,
            "model_version": "test-v1",
        },
    }


@pytest.fixture
def producer_context(monkeypatch):
    native = Mock()

    native.poll.return_value = 0
    native.flush.return_value = 0

    monkeypatch.setattr(
        producer,
        "Producer",
        Mock(return_value=native),
    )

    return producer.KafkaProducer(), native


def test_prometheus_enqueue_metric(producer_context):
    client, _ = producer_context

    labels = {
        "event_type": "chat.signal",
    }

    before = INGESTION_REGISTRY.get_sample_value(
        "creator_ingestion_kafka_enqueued_total",
        labels,
    )

    assert before is not None

    client.publish(make_event())

    after = INGESTION_REGISTRY.get_sample_value(
        "creator_ingestion_kafka_enqueued_total",
        labels,
    )

    assert after == before + 1


@pytest.mark.parametrize(
    ("delivery_error", "result"),
    [
        (None, "success"),
        (
            KafkaError(KafkaError._MSG_TIMED_OUT),
            "failure",
        ),
    ],
)
def test_prometheus_delivery_metric(
    producer_context,
    delivery_error,
    result,
):
    client, native = producer_context

    labels = {
        "event_type": "chat.signal",
        "result": result,
    }

    before = INGESTION_REGISTRY.get_sample_value(
        "creator_ingestion_kafka_deliveries_total",
        labels,
    )

    assert before is not None

    client.publish(make_event())

    callback = native.produce.call_args.kwargs["on_delivery"]

    callback(delivery_error, Mock())

    after = INGESTION_REGISTRY.get_sample_value(
        "creator_ingestion_kafka_deliveries_total",
        labels,
    )

    assert after == before + 1


def test_prometheus_backpressure_metric(
    producer_context,
    monkeypatch,
):
    client, native = producer_context

    native.produce.side_effect = BufferError()

    monkeypatch.setattr(
        producer,
        "time",
        SimpleNamespace(
            monotonic=Mock(
                side_effect=[100.0, 101.1],
            ),
        ),
    )

    labels = {
        "stage": "producer",
    }

    before = INGESTION_REGISTRY.get_sample_value(
        "creator_ingestion_backpressure_total",
        labels,
    )

    assert before is not None

    with pytest.raises(producer.ProducerBackpressure):
        client.publish(make_event())

    after = INGESTION_REGISTRY.get_sample_value(
        "creator_ingestion_backpressure_total",
        labels,
    )

    assert after == before + 1
