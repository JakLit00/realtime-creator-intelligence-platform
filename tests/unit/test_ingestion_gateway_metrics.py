from datetime import UTC, datetime
from threading import Event
from unittest.mock import Mock

import pytest

from src.ingestion import gateway
from src.ingestion.chat import ChatMessage
from src.ingestion.config import GatewayConfig
from src.ingestion.events import Classification
from src.ingestion.metrics import INGESTION_REGISTRY
from src.ingestion.source_health import GapTracker


def sample(
    name: str,
    labels: dict[str, str] | None = None,
) -> float:
    return (
        INGESTION_REGISTRY.get_sample_value(
            name,
            labels or {},
        )
        or 0.0
    )


def make_message() -> ChatMessage:
    return ChatMessage(
        event_id="a" * 64,
        channel_id="1001",
        event_time="2026-12-15T17:00:00Z",
        text="Synthetic benchmark message",
    )


def test_chat_classification_metrics(monkeypatch):
    message = make_message()

    classifier = Mock(
        return_value=[
            Classification(
                intent="QUESTION",
                topic=None,
                confidence=0.95,
                model_version="test-v1",
            )
        ],
    )

    monkeypatch.setattr(
        gateway,
        "run_eventsub",
        Mock(return_value=iter([message])),
    )

    received_before = sample(
        "creator_ingestion_chat_received_total",
    )

    classified_before = sample(
        "creator_ingestion_classifications_total",
        {"intent": "QUESTION"},
    )

    batches_before = sample(
        "creator_ingestion_nlp_batches_total",
        {"result": "success"},
    )

    duration_count_before = sample(
        "creator_ingestion_nlp_batch_duration_seconds_count",
    )

    events = list(
        gateway.chat_events(
            Mock(),
            classifier,
            Mock(),
            Event(),
        )
    )

    assert len(events) == 1

    assert (
        sample(
            "creator_ingestion_chat_received_total",
        )
        == received_before + 1
    )

    assert (
        sample(
            "creator_ingestion_classifications_total",
            {"intent": "QUESTION"},
        )
        == classified_before + 1
    )

    assert (
        sample(
            "creator_ingestion_nlp_batches_total",
            {"result": "success"},
        )
        == batches_before + 1
    )

    assert (
        sample(
            "creator_ingestion_nlp_batch_duration_seconds_count",
        )
        == duration_count_before + 1
    )

    assert (
        sample(
            "creator_ingestion_queue_depth",
            {"stage": "chat"},
        )
        == 0
    )


def test_failed_classification_metric(monkeypatch):
    monkeypatch.setattr(
        gateway,
        "run_eventsub",
        Mock(
            return_value=iter([make_message()]),
        ),
    )

    before = sample(
        "creator_ingestion_nlp_batches_total",
        {"result": "failure"},
    )

    with pytest.raises(RuntimeError):
        list(
            gateway.chat_events(
                Mock(),
                Mock(
                    side_effect=RuntimeError("Controlled NLP failure."),
                ),
                Mock(),
                Event(),
            )
        )

    assert (
        sample(
            "creator_ingestion_nlp_batches_total",
            {"result": "failure"},
        )
        == before + 1
    )


def test_source_health_transition_metric():
    stop = Event()

    event = GapTracker("EVENTSUB").open_gap(
        "CONNECTION_LOST",
        datetime.now(UTC),
    )

    assert event is not None

    labels = {
        "transport": "EVENTSUB",
        "status": "GAP_OPEN",
        "reason": "CONNECTION_LOST",
    }

    before = sample(
        "creator_ingestion_source_health_transitions_total",
        labels,
    )

    def source():
        stop.set()
        yield event

    gateway.coordinate_workers(
        {"eventsub": source},
        Mock(),
        GatewayConfig(
            channel_ids=("1001",),
        ),
        stop,
    )

    assert (
        sample(
            "creator_ingestion_source_health_transitions_total",
            labels,
        )
        == before + 1
    )

    assert (
        sample(
            "creator_ingestion_gateway_running",
        )
        == 0
    )


def test_worker_failure_metric():
    labels = {
        "stage": "eventsub",
        "reason": "WORKER_FAILED",
    }

    before = sample(
        "creator_ingestion_worker_failures_total",
        labels,
    )

    with pytest.raises(gateway.GatewayError):
        gateway.coordinate_workers(
            {
                "eventsub": Mock(
                    side_effect=RuntimeError("Controlled source failure."),
                ),
            },
            Mock(),
            GatewayConfig(
                channel_ids=("1001",),
            ),
            Event(),
        )

    assert (
        sample(
            "creator_ingestion_worker_failures_total",
            labels,
        )
        == before + 1
    )
