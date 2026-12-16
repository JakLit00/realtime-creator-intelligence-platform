import json
from typing import Any

import pytest

from src.common.topics import EVENT_TOPICS
from src.streaming.deserialization import MAX_RECORD_BYTES, decode_record


def make_event(
    event_type: str,
    payload: dict[str, Any],
    **overrides: Any,
) -> dict[str, Any]:
    event = {
        "schema_version": 1,
        "event_id": "event-001",
        "event_type": event_type,
        "event_time": "2026-12-15T17:00:00Z",
        "ingested_at": "2026-12-15T17:00:01Z",
        "source": "synthetic",
        "channel_id": "channel-001",
        "stream_id": "stream-001",
        "payload": payload,
    }

    event.update(overrides)

    return event


def encode(event: dict[str, Any]) -> bytes:
    return json.dumps(event).encode("utf-8")


@pytest.fixture
def chat_event() -> dict[str, Any]:
    return make_event(
        "chat.signal",
        {
            "intent": "TECHNICAL_ISSUE",
            "topic": "AUDIO",
            "confidence": 0.94,
            "model_version": "test-model-v1",
        },
    )


def test_valid_chat_signal(chat_event: dict[str, Any]) -> None:
    result = decode_record(
        EVENT_TOPICS["chat.signal"],
        b"channel-001",
        encode(chat_event),
    )

    assert result.valid
    assert result.event == chat_event
    assert result.error_code is None


@pytest.mark.parametrize("viewer_count", [1500, 1500.0, 0])
def test_valid_stream_snapshot(viewer_count: int | float) -> None:
    event = make_event(
        "stream.snapshot",
        {
            "status": "ONLINE",
            "category_id": "category-001",
            "viewer_count": viewer_count,
            "started_at": "2026-12-15T16:00:00Z",
        },
    )

    result = decode_record(
        EVENT_TOPICS["stream.snapshot"],
        b"channel-001",
        encode(event),
    )

    assert result.valid
    assert result.event is not None
    assert type(result.event["payload"]["viewer_count"]) is int


def test_valid_source_health() -> None:
    event = make_event(
        "source.health",
        {
            "gap_id": "gap-001",
            "source_session_id": "session-001",
            "transport": "SYNTHETIC",
            "status": "GAP_OPEN",
            "reason": "CONNECTION_LOST",
            "gap_start": "2026-12-15T16:59:00Z",
            "gap_end": None,
        },
        channel_id=None,
        stream_id=None,
    )

    result = decode_record(
        EVENT_TOPICS["source.health"],
        b"session-001",
        encode(event),
    )

    assert result.valid


@pytest.mark.parametrize(
    "value",
    [
        None,
        b"",
        b"invalid",
        b"{",
        b"\xff",
        b'{"value": NaN}',
        b'{"value": Infinity}',
        b'{"value": -Infinity}',
        b'{"schema_version": 1, "schema_version": 2}',
        b'{"payload": {"intent": "OTHER", "intent": "QUESTION"}}',
        b'{"value": "\\ud800"}',
        b"x" * (MAX_RECORD_BYTES + 1),
    ],
)
def test_deserialization_failure(value: bytes | None) -> None:
    result = decode_record(
        EVENT_TOPICS["chat.signal"],
        b"channel-001",
        value,
    )

    assert not result.valid
    assert result.event is None
    assert result.error_code == "DESERIALIZATION_FAILED"


@pytest.mark.parametrize("key", [None, b"", b"incorrect-channel"])
def test_invalid_partition_key(
    chat_event: dict[str, Any],
    key: bytes | None,
) -> None:
    result = decode_record(
        EVENT_TOPICS["chat.signal"],
        key,
        encode(chat_event),
    )

    assert result.error_code == "INVALID_SCHEMA"
    assert result.event is None


@pytest.mark.parametrize(
    "topic",
    [
        "unknown.topic",
        EVENT_TOPICS["stream.snapshot"],
        EVENT_TOPICS["dead.letter"],
    ],
)
def test_invalid_topic(
    chat_event: dict[str, Any],
    topic: str,
) -> None:
    result = decode_record(
        topic,
        b"channel-001",
        encode(chat_event),
    )

    assert result.error_code == "INVALID_SCHEMA"
    assert result.event is None


@pytest.mark.parametrize("version", [0, 2, "1", True, None])
def test_unsupported_version(
    chat_event: dict[str, Any],
    version: object,
) -> None:
    chat_event["schema_version"] = version

    result = decode_record(
        EVENT_TOPICS["chat.signal"],
        b"channel-001",
        encode(chat_event),
    )

    assert result.error_code == "UNSUPPORTED_SCHEMA_VERSION"


def test_invalid_timestamp(chat_event: dict[str, Any]) -> None:
    chat_event["event_time"] = "2026-12-15T17:00:30Z"

    result = decode_record(
        EVENT_TOPICS["chat.signal"],
        b"channel-001",
        encode(chat_event),
    )

    assert result.error_code == "INVALID_TIMESTAMP"


def test_sensitive_payload_not_returned(
    chat_event: dict[str, Any],
) -> None:
    secret_text = "synthetic-private-message"
    chat_event["payload"]["message"] = secret_text

    result = decode_record(
        EVENT_TOPICS["chat.signal"],
        b"channel-001",
        encode(chat_event),
    )

    assert result.error_code == "INVALID_SCHEMA"
    assert result.event is None
    assert secret_text not in repr(result)


def test_viewer_count_overflow() -> None:
    event = make_event(
        "stream.snapshot",
        {
            "status": "ONLINE",
            "category_id": "category-001",
            "viewer_count": 2**63,
            "started_at": "2026-12-15T16:00:00Z",
        },
    )

    result = decode_record(
        EVENT_TOPICS["stream.snapshot"],
        b"channel-001",
        encode(event),
    )

    assert result.error_code == "INVALID_SCHEMA"
    assert result.event is None
