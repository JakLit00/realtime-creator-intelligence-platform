import json
from datetime import UTC, datetime, timedelta

import pytest

from src.common.validation import EventValidationError
from src.ingestion.chat import ChatMessage
from src.ingestion.events import (
    Classification,
    build_chat_signal,
    build_stream_snapshot,
)
from src.ingestion.helix import LiveStream

NOW = datetime(2026, 12, 15, 17, 0, tzinfo=UTC)
TIMESTAMP = "2026-12-15T17:00:00Z"


@pytest.fixture
def message() -> ChatMessage:
    return ChatMessage(
        event_id="a" * 64,
        channel_id="1001",
        event_time=TIMESTAMP,
        text="Synthetic private message",
    )


@pytest.fixture
def classification() -> Classification:
    return Classification(
        intent="TECHNICAL_ISSUE",
        topic="AUDIO",
        confidence=0.95,
        model_version="test-v1",
    )


@pytest.fixture
def stream() -> LiveStream:
    return LiveStream(
        channel_id="1001",
        stream_id="9001",
        category_id="5001",
        viewer_count=1500,
        started_at=TIMESTAMP,
    )


def test_chat_signal(
    message: ChatMessage,
    classification: Classification,
) -> None:
    event = build_chat_signal(
        message,
        classification,
        NOW,
        stream_id="9001",
    )

    assert event["event_id"] == message.event_id
    assert event["event_type"] == "chat.signal"
    assert event["channel_id"] == "1001"
    assert event["stream_id"] == "9001"
    assert event["event_time"] == TIMESTAMP

    assert event["payload"] == {
        "intent": "TECHNICAL_ISSUE",
        "topic": "AUDIO",
        "confidence": 0.95,
        "model_version": "test-v1",
        "farewell": False,
    }

    assert message.text not in json.dumps(event)


def test_chat_signal_without_stream(
    message: ChatMessage,
    classification: Classification,
) -> None:
    event = build_chat_signal(
        message,
        classification,
        NOW,
    )

    assert event["stream_id"] is None


def test_unclassified_signal(
    message: ChatMessage,
) -> None:
    event = build_chat_signal(
        message,
        Classification(
            intent="UNCLASSIFIED",
            topic=None,
            confidence=None,
            model_version=None,
        ),
        NOW,
    )

    assert event["payload"]["intent"] == "UNCLASSIFIED"
    assert event["payload"]["confidence"] is None


@pytest.mark.parametrize("confidence", [-0.1, 1.1])
def test_invalid_confidence(
    message: ChatMessage,
    confidence: float,
) -> None:
    with pytest.raises(EventValidationError):
        build_chat_signal(
            message,
            Classification(
                intent="QUESTION",
                topic=None,
                confidence=confidence,
                model_version="test-v1",
            ),
            NOW,
        )


def test_snapshot(stream: LiveStream) -> None:
    event = build_stream_snapshot(stream, NOW)

    assert event["event_type"] == "stream.snapshot"
    assert event["source"] == "twitch"
    assert event["channel_id"] == "1001"
    assert event["stream_id"] == "9001"
    assert event["event_time"] == TIMESTAMP

    assert event["payload"] == {
        "status": "ONLINE",
        "category_id": "5001",
        "viewer_count": 1500,
        "started_at": TIMESTAMP,
    }


def test_snapshot_unique_ids(stream: LiveStream) -> None:
    first = build_stream_snapshot(stream, NOW)
    second = build_stream_snapshot(
        stream,
        NOW + timedelta(seconds=30),
    )

    assert first["event_id"] != second["event_id"]


def test_snapshot_invalid_timestamp(
    stream: LiveStream,
) -> None:
    with pytest.raises(EventValidationError):
        build_stream_snapshot(
            stream,
            NOW - timedelta(seconds=30),
        )


@pytest.mark.parametrize(
    "intent",
    [
        "QUESTION",
        "CONTENT_REQUEST",
        "TECHNICAL_ISSUE",
        "POSITIVE_FEEDBACK",
        "NEGATIVE_FEEDBACK",
        "REACTION",
        "OTHER",
    ],
)
def test_supported_classification_intents(
    message: ChatMessage,
    intent: str,
) -> None:
    event = build_chat_signal(
        message,
        Classification(
            intent=intent,
            topic=("AUDIO" if intent == "TECHNICAL_ISSUE" else None),
            confidence=0.95,
            model_version="test-v1",
        ),
        NOW,
    )

    assert event["payload"]["intent"] == intent
    assert message.text not in json.dumps(event)
