from typing import Any

import pytest

from src.common.validation import (
    EventValidationError,
    get_validators,
    validate_event,
)


def make_event(
    event_type: str,
    payload: dict[str, Any],
    **overrides: Any,
) -> dict[str, Any]:
    event = {
        "schema_version": 1,
        "event_id": "test-event-001",
        "event_type": event_type,
        "event_time": "2026-12-15T17:00:00Z",
        "ingested_at": "2026-12-15T17:00:01Z",
        "source": "synthetic",
        "channel_id": "test-channel-001",
        "stream_id": "test-stream-001",
        "payload": payload,
    }

    event.update(overrides)
    return event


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


def test_all_validators_loaded() -> None:
    assert len(get_validators()) == 4


def test_valid_chat_signal(chat_event: dict[str, Any]) -> None:
    validate_event(chat_event)


def test_unclassified_chat_signal(chat_event: dict[str, Any]) -> None:
    chat_event["payload"] = {
        "intent": "UNCLASSIFIED",
        "topic": None,
        "confidence": None,
        "model_version": None,
    }

    validate_event(chat_event)


def test_valid_online_snapshot() -> None:
    event = make_event(
        "stream.snapshot",
        {
            "status": "ONLINE",
            "category_id": "test-category",
            "viewer_count": 1500,
            "started_at": "2026-12-15T16:00:00Z",
        },
    )

    validate_event(event)


def test_valid_offline_snapshot() -> None:
    event = make_event(
        "stream.snapshot",
        {
            "status": "OFFLINE",
            "category_id": None,
            "viewer_count": None,
            "started_at": None,
        },
        stream_id=None,
    )

    validate_event(event)


@pytest.mark.parametrize(
    ("status", "gap_end"),
    [
        ("GAP_OPEN", None),
        ("GAP_CLOSED", "2026-12-15T16:59:30Z"),
    ],
)
def test_valid_source_health(
    status: str,
    gap_end: str | None,
) -> None:
    event = make_event(
        "source.health",
        {
            "gap_id": "test-gap",
            "source_session_id": "test-session",
            "transport": "SYNTHETIC",
            "status": status,
            "reason": "CONNECTION_LOST",
            "gap_start": "2026-12-15T16:59:00Z",
            "gap_end": gap_end,
        },
    )

    validate_event(event)


def test_valid_dead_letter() -> None:
    event = make_event(
        "dead.letter",
        {
            "component": "INGESTION",
            "error_code": "INVALID_SCHEMA",
            "original_event_id": "test-invalid-event",
            "original_event_type": "chat.signal",
            "retry_count": 0,
        },
    )

    validate_event(event)


@pytest.mark.parametrize(
    "updates",
    [
        {"event_type": "unknown.event"},
        {"event_time": "invalid-timestamp"},
        {"event_time": "2026-12-15T17:00:00+00:00"},
        {"event_id": ""},
        {"channel_id": None},
        {"username": "synthetic-user"},
        {"user_id": "synthetic-user-id"},
    ],
)
def test_invalid_envelope(
    chat_event: dict[str, Any],
    updates: dict[str, Any],
) -> None:
    chat_event.update(updates)

    with pytest.raises(EventValidationError) as error:
        validate_event(chat_event)

    assert error.value.code == "INVALID_SCHEMA"


@pytest.mark.parametrize("version", [0, 2, "1", True, 1.0, None])
def test_unsupported_schema_version(
    chat_event: dict[str, Any],
    version: object,
) -> None:
    chat_event["schema_version"] = version

    with pytest.raises(EventValidationError) as error:
        validate_event(chat_event)

    assert error.value.code == "UNSUPPORTED_SCHEMA_VERSION"


@pytest.mark.parametrize(
    "updates",
    [
        {"message": "Synthetic private text"},
        {"embedding": [0.1, 0.2]},
        {"confidence": -0.1},
        {"confidence": 1.1},
        {"confidence": float("nan")},
        {"confidence": float("inf")},
        {"confidence": None},
        {"intent": "UNKNOWN"},
        {"model_version": None},
    ],
)
def test_invalid_chat_payload(
    chat_event: dict[str, Any],
    updates: dict[str, Any],
) -> None:
    chat_event["payload"].update(updates)

    with pytest.raises(EventValidationError) as error:
        validate_event(chat_event)

    assert error.value.code == "INVALID_SCHEMA"


def test_invalid_event_time(chat_event: dict[str, Any]) -> None:
    chat_event["event_time"] = "2026-12-15T17:00:10Z"

    with pytest.raises(EventValidationError) as error:
        validate_event(chat_event)

    assert error.value.code == "INVALID_TIMESTAMP"


def test_clock_skew_tolerance(chat_event: dict[str, Any]) -> None:
    chat_event["event_time"] = "2026-12-15T17:00:05Z"

    validate_event(chat_event)


def test_unexpected_event_type(chat_event: dict[str, Any]) -> None:
    with pytest.raises(EventValidationError) as error:
        validate_event(
            chat_event,
            expected_event_type="stream.snapshot",
        )

    assert error.value.code == "INVALID_SCHEMA"


def test_negative_viewer_count() -> None:
    event = make_event(
        "stream.snapshot",
        {
            "status": "ONLINE",
            "category_id": "test-category",
            "viewer_count": -1,
            "started_at": "2026-12-15T16:00:00Z",
        },
    )

    with pytest.raises(EventValidationError):
        validate_event(event)


def test_invalid_stream_start() -> None:
    event = make_event(
        "stream.snapshot",
        {
            "status": "ONLINE",
            "category_id": "test-category",
            "viewer_count": 100,
            "started_at": "2026-12-15T18:00:00Z",
        },
    )

    with pytest.raises(EventValidationError) as error:
        validate_event(event)

    assert error.value.code == "INVALID_TIMESTAMP"


def test_invalid_gap_interval() -> None:
    event = make_event(
        "source.health",
        {
            "gap_id": "test-gap",
            "source_session_id": "test-session",
            "transport": "SYNTHETIC",
            "status": "GAP_CLOSED",
            "reason": "CONNECTION_LOST",
            "gap_start": "2026-12-15T16:59:00Z",
            "gap_end": "2026-12-15T16:58:00Z",
        },
    )

    with pytest.raises(EventValidationError) as error:
        validate_event(event)

    assert error.value.code == "INVALID_TIMESTAMP"


def test_error_does_not_expose_payload(
    chat_event: dict[str, Any],
) -> None:
    sensitive_text = "synthetic-sensitive-content"
    chat_event["payload"]["message"] = sensitive_text

    with pytest.raises(EventValidationError) as error:
        validate_event(chat_event)

    assert sensitive_text not in str(error.value)


@pytest.mark.parametrize("event", [None, [], "invalid", 123])
def test_non_object_event(event: object) -> None:
    with pytest.raises(EventValidationError) as error:
        validate_event(event)

    assert error.value.code == "INVALID_SCHEMA"


@pytest.mark.parametrize(
    "missing",
    [
        None,
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
    ],
)
def test_dead_letter_kafka_metadata(
    missing: str | None,
) -> None:
    payload = {
        "component": "STREAMING",
        "error_code": "INVALID_SCHEMA",
        "original_event_id": None,
        "original_event_type": "chat.signal",
        "retry_count": 0,
        "kafka_topic": "creator.chat.signals.v1",
        "kafka_partition": 0,
        "kafka_offset": 100,
    }

    if missing is not None:
        del payload[missing]

    event = make_event(
        "dead.letter",
        payload,
        channel_id=None,
        stream_id=None,
    )

    if missing is None:
        validate_event(event)
    else:
        with pytest.raises(EventValidationError):
            validate_event(event)
