import json
from datetime import UTC, datetime

import pytest

from src.common.topics import EVENT_TOPICS
from src.common.validation import EventValidationError, validate_event
from src.ingestion.chat import ChatMessage
from src.ingestion.events import Classification, build_chat_signal
from src.streaming.deserialization import decode_record

NOW = datetime(2026, 12, 15, 17, 0, tzinfo=UTC)
TOPIC = EVENT_TOPICS["chat.signal"]


def make_event(text: str = "bye bye!") -> dict:
    message = ChatMessage(
        event_id="a" * 64,
        channel_id="1001",
        event_time="2026-12-15T17:00:00Z",
        text=text,
    )

    classification = Classification(
        intent="UNCLASSIFIED",
        topic=None,
        confidence=None,
        model_version=None,
    )

    return build_chat_signal(
        message,
        classification,
        NOW,
        source="synthetic",
    )


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("bye bye!", True),
        ("Thanks for the stream!", True),
        ("stream crashed", False),
        ("synthetic-private-message", False),
    ],
)
def test_farewell_event(text: str, expected: bool) -> None:
    event = make_event(text)

    assert event["payload"]["farewell"] is expected
    assert event["payload"]["intent"] == "UNCLASSIFIED"
    assert text not in json.dumps(event)

    validate_event(event)


def test_legacy_event_without_farewell() -> None:
    event = make_event()
    del event["payload"]["farewell"]

    validate_event(event)

    decoded = decode_record(
        TOPIC,
        b"1001",
        json.dumps(event).encode("utf-8"),
    )

    assert decoded.valid
    assert decoded.event is not None
    assert "farewell" not in decoded.event["payload"]


@pytest.mark.parametrize("value", [True, False])
def test_farewell_decoder(value: bool) -> None:
    event = make_event()
    event["payload"]["farewell"] = value

    decoded = decode_record(
        TOPIC,
        b"1001",
        json.dumps(event).encode("utf-8"),
    )

    assert decoded.valid
    assert decoded.event is not None
    assert decoded.event["payload"]["farewell"] is value


@pytest.mark.parametrize(
    "value",
    [
        "true",
        "false",
        1,
        0,
        None,
        [],
        {},
    ],
)
def test_invalid_farewell_type(value: object) -> None:
    event = make_event()
    event["payload"]["farewell"] = value

    with pytest.raises(EventValidationError):
        validate_event(event)

    decoded = decode_record(
        TOPIC,
        b"1001",
        json.dumps(event).encode("utf-8"),
    )

    assert not decoded.valid
    assert decoded.event is None
    assert decoded.error_code == "INVALID_SCHEMA"
