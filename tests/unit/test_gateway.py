import json
from collections.abc import Iterator
from datetime import UTC, datetime
from queue import Full, Queue
from threading import Barrier, Event
from typing import Any
from unittest.mock import Mock

import pytest

from src.common.validation import EventValidationError
from src.ingestion import gateway
from src.ingestion.chat import ChatMessage
from src.ingestion.config import GatewayConfig
from src.ingestion.events import Classification
from src.ingestion.eventsub_client import EventSubClient, ModerationNotice
from src.ingestion.producer import KafkaProducer
from src.ingestion.source_health import GapTracker, GatewayStop, shutdown_gap_reason

NOW = datetime(2026, 12, 15, 17, 0, tzinfo=UTC)
TIMESTAMP = "2026-12-15T17:00:00Z"


@pytest.fixture
def config() -> GatewayConfig:
    return GatewayConfig(
        channel_ids=("1001",),
        queue_capacity=4,
        queue_put_timeout=0.1,
        kafka_poll_interval=0.01,
    )


@pytest.fixture
def stop() -> GatewayStop:
    return GatewayStop()


@pytest.fixture
def producer() -> Mock:
    return Mock(spec=KafkaProducer)


@pytest.fixture
def client() -> Mock:
    return Mock(spec=EventSubClient)


@pytest.fixture
def health_event() -> dict[str, Any]:
    event = GapTracker("EVENTSUB").open_gap("CONNECTION_LOST", NOW)
    assert event is not None
    return event


@pytest.fixture
def message() -> ChatMessage:
    return ChatMessage(
        event_id="a" * 64,
        channel_id="1001",
        event_time=TIMESTAMP,
        text="Synthetic private message",
    )


@pytest.fixture
def classifier() -> Mock:
    return Mock(
        return_value=[
            Classification(
                intent="TECHNICAL_ISSUE",
                topic="AUDIO",
                confidence=0.95,
                model_version="test-v1",
            )
        ]
    )


def test_chat_event_routing(
    client: Mock,
    classifier: Mock,
    message: ChatMessage,
    health_event: dict[str, Any],
    stop: Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    notice = ModerationNotice(
        channel_id="1001",
        event_time=TIMESTAMP,
        event_type="channel.chat.message_delete",
        target_event_id=message.event_id,
    )
    moderation_handler = Mock()
    monkeypatch.setattr(
        gateway, "run_eventsub", Mock(return_value=iter([message, notice, health_event]))
    )
    events = list(gateway.chat_events(client, classifier, moderation_handler, stop))
    assert len(events) == 2
    signal = events[0]
    assert signal["event_type"] == "chat.signal"
    assert signal["event_id"] == message.event_id
    assert signal["payload"]["intent"] == "TECHNICAL_ISSUE"
    assert message.text not in json.dumps(signal)
    assert events[1] == health_event
    classifier.assert_called_once_with([message])
    moderation_handler.assert_called_once_with(notice)


def test_classifier_failure_closes_source(
    client: Mock,
    classifier: Mock,
    message: ChatMessage,
    stop: Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cleanup = Mock()

    def source() -> Iterator[ChatMessage]:
        try:
            yield message
        finally:
            cleanup()

    classifier.side_effect = RuntimeError("Synthetic classification failure.")
    monkeypatch.setattr(gateway, "run_eventsub", Mock(return_value=source()))
    with pytest.raises(RuntimeError):
        list(gateway.chat_events(client, classifier, Mock(), stop))
    cleanup.assert_called_once()


def test_invalid_classification_rejected(
    client: Mock,
    classifier: Mock,
    message: ChatMessage,
    stop: Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    classifier.return_value = [
        Classification(
            intent="INVALID_INTENT",
            topic=None,
            confidence=0.95,
            model_version="test-v1",
        )
    ]
    monkeypatch.setattr(gateway, "run_eventsub", Mock(return_value=iter([message])))
    with pytest.raises(EventValidationError):
        list(gateway.chat_events(client, classifier, Mock(), stop))


def test_workers_and_graceful_shutdown(
    config: GatewayConfig,
    producer: Mock,
    health_event: dict[str, Any],
    stop: GatewayStop,
) -> None:
    barrier = Barrier(2, action=stop.request_planned_shutdown, timeout=5)

    def source(event_id: str) -> Iterator[dict[str, Any]]:
        event = {**health_event, "event_id": event_id}
        yield event
        barrier.wait()

    gateway.coordinate_workers(
        {
            "eventsub": lambda: source("eventsub-test"),
            "helix": lambda: source("helix-test"),
        },
        producer,
        config,
        stop,
    )
    assert producer.publish.call_count == 2
    published_ids = {call.args[0]["event_id"] for call in producer.publish.call_args_list}
    assert published_ids == {"eventsub-test", "helix-test"}
    assert stop.is_set()
    assert shutdown_gap_reason(stop) == "PLANNED_SHUTDOWN"
    producer.flush.assert_called_once()


def test_worker_failure(config: GatewayConfig, producer: Mock, stop: Event) -> None:
    source = Mock(side_effect=RuntimeError("Synthetic sensitive error."))
    with pytest.raises(gateway.GatewayError, match="eventsub: WORKER_FAILED") as error:
        gateway.coordinate_workers({"eventsub": source}, producer, config, stop)
    assert "Synthetic sensitive error" not in str(error.value)
    assert stop.is_set()
    assert shutdown_gap_reason(stop) == "UNPLANNED_SHUTDOWN"
    producer.flush.assert_called_once()


def test_unexpected_worker_exit(config: GatewayConfig, producer: Mock, stop: Event) -> None:
    with pytest.raises(gateway.GatewayError, match="eventsub: UNEXPECTED_EXIT"):
        gateway.coordinate_workers({"eventsub": lambda: iter([])}, producer, config, stop)
    assert stop.is_set()
    producer.flush.assert_called_once()


def test_invalid_event_not_published(
    config: GatewayConfig,
    producer: Mock,
    health_event: dict[str, Any],
    stop: Event,
) -> None:
    health_event["raw_message"] = "Forbidden content"
    with pytest.raises(gateway.GatewayError, match="eventsub: WORKER_FAILED"):
        gateway.coordinate_workers(
            {"eventsub": lambda: iter([health_event])}, producer, config, stop
        )
    producer.publish.assert_not_called()
    producer.flush.assert_called_once()


def test_gateway_backpressure(
    config: GatewayConfig,
    producer: Mock,
    health_event: dict[str, Any],
    stop: Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pending = Queue(maxsize=1)
    monkeypatch.setattr(pending, "put", Mock(side_effect=Full()))
    monkeypatch.setattr(gateway, "Queue", Mock(return_value=pending))
    with pytest.raises(gateway.GatewayError, match="eventsub: BACKPRESSURE"):
        gateway.coordinate_workers(
            {"eventsub": lambda: iter([health_event])}, producer, config, stop
        )
    assert stop.is_set()
    producer.publish.assert_not_called()
    producer.flush.assert_called_once()


def test_publication_failure(
    config: GatewayConfig,
    producer: Mock,
    health_event: dict[str, Any],
    stop: Event,
) -> None:
    producer.publish.side_effect = RuntimeError("Synthetic Kafka failure.")

    def source() -> Iterator[dict[str, Any]]:
        yield health_event
        assert stop.wait(timeout=2)

    with pytest.raises(gateway.GatewayError, match="Kafka publication or shutdown failed"):
        gateway.coordinate_workers({"eventsub": source}, producer, config, stop)
    assert stop.is_set()
    assert shutdown_gap_reason(stop) == "UNPLANNED_SHUTDOWN"
    producer.publish.assert_called_once()
    producer.flush.assert_called_once()


def test_flush_failure(config: GatewayConfig, producer: Mock, stop: Event) -> None:
    producer.flush.side_effect = RuntimeError("Synthetic flush failure.")
    with pytest.raises(gateway.GatewayError, match="Kafka publication or shutdown failed"):
        gateway.coordinate_workers({}, producer, config, stop)
    assert stop.is_set()
    producer.flush.assert_called_once()


def test_chat_batch_size(
    client: Mock,
    classifier: Mock,
    message: ChatMessage,
    stop: Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    result = classifier.return_value[0]
    classifier.side_effect = lambda messages: [result] * len(messages)
    monkeypatch.setattr(gateway, "run_eventsub", Mock(return_value=iter([message] * 65)))
    events = list(
        gateway.chat_events(client, classifier, Mock(), stop, batch_size=32, batch_timeout=5.0)
    )
    assert len(events) == 65
    assert [len(call.args[0]) for call in classifier.call_args_list] == [32, 32, 1]


def test_sparse_chat_flush(
    client: Mock,
    classifier: Mock,
    message: ChatMessage,
    stop: Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    published = Event()

    def source() -> Iterator[ChatMessage]:
        yield message
        if not published.wait(timeout=2):
            raise RuntimeError("Batch was not flushed.")

    monkeypatch.setattr(gateway, "run_eventsub", Mock(return_value=source()))
    events = []
    for event in gateway.chat_events(client, classifier, Mock(), stop, batch_timeout=0.05):
        events.append(event)
        published.set()
    assert len(events) == 1
    classifier.assert_called_once_with([message])


def test_batch_cardinality_mismatch(
    client: Mock,
    classifier: Mock,
    message: ChatMessage,
    stop: Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    classifier.return_value = []
    monkeypatch.setattr(gateway, "run_eventsub", Mock(return_value=iter([message])))
    with pytest.raises(ValueError):
        list(gateway.chat_events(client, classifier, Mock(), stop))


def test_injected_chat_source(
    classifier: Mock,
    message: ChatMessage,
    stop: Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    original = Mock(side_effect=AssertionError("Static source must not be used."))

    monkeypatch.setattr(
        gateway,
        "run_eventsub",
        original,
    )

    events = list(
        gateway.chat_events(
            None,
            classifier,
            Mock(),
            stop,
            source_factory=lambda: iter([message]),
        )
    )

    assert len(events) == 1
    assert events[0]["event_type"] == "chat.signal"
    assert events[0]["event_id"] == message.event_id

    classifier.assert_called_once_with([message])

    original.assert_not_called()
