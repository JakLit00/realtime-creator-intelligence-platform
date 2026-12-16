import hmac
from typing import Any

import pytest

from src.ingestion import chat
from src.ingestion.eventsub import EventSubFrame

CHANNEL_ID = "1001"
MESSAGE_ID = "550e8400-e29b-41d4-a716-446655440000"
SECOND_MESSAGE_ID = "550e8400-e29b-41d4-a716-446655440001"
TIMESTAMP = "2026-12-15T17:00:00.123456789Z"

HMAC_KEY = b"a" * 32
SECOND_KEY = b"b" * 32

ALLOWED_CHANNELS = frozenset({"1001", "1002"})
MESSAGE_TEXT = "Could you fix the audio?"


@pytest.fixture
def payload() -> dict[str, Any]:
    return {
        "subscription": {
            "type": "channel.chat.message",
            "version": "1",
            "status": "enabled",
            "condition": {
                "broadcaster_user_id": CHANNEL_ID,
                "user_id": "2001",
            },
        },
        "event": {
            "broadcaster_user_id": CHANNEL_ID,
            "message_id": MESSAGE_ID,
            "chatter_user_id": "synthetic-viewer-id",
            "chatter_user_login": "synthetic-viewer-login",
            "chatter_user_name": "Synthetic Viewer",
            "message": {
                "text": MESSAGE_TEXT,
                "fragments": [],
            },
            "badges": [],
            "color": "#FFFFFF",
            "reply": None,
            "cheer": None,
            "source_broadcaster_user_id": None,
        },
    }


def extract(
    payload: dict[str, Any],
    message_type: str = "notification",
) -> chat.ChatMessage | None:
    frame = EventSubFrame(
        message_id="test-frame-id",
        message_type=message_type,
        timestamp=TIMESTAMP,
        payload=payload,
    )

    return chat.extract_chat_message(
        frame,
        ALLOWED_CHANNELS,
        HMAC_KEY,
    )


def test_extract_and_minimize(
    payload: dict[str, Any],
) -> None:
    result = extract(payload)

    assert result is not None
    assert result.channel_id == CHANNEL_ID
    assert result.event_time == TIMESTAMP
    assert result.text == MESSAGE_TEXT

    assert len(result.event_id) == 64
    assert result.event_id != MESSAGE_ID

    assert set(vars(result)) == {
        "event_id",
        "channel_id",
        "event_time",
        "text",
        "fragments",
    }

    representation = repr(result)

    assert MESSAGE_TEXT not in representation
    assert MESSAGE_ID not in representation
    assert "synthetic-viewer-id" not in representation
    assert "synthetic-viewer-login" not in representation
    assert "Synthetic Viewer" not in representation


def test_hmac_determinism_and_normalization() -> None:
    first = chat.pseudonymize_message_id(
        CHANNEL_ID,
        MESSAGE_ID,
        HMAC_KEY,
    )

    second = chat.pseudonymize_message_id(
        CHANNEL_ID,
        MESSAGE_ID.upper(),
        HMAC_KEY,
    )

    expected = hmac.new(
        HMAC_KEY,
        f"{CHANNEL_ID}:{MESSAGE_ID}".encode(),
        "sha256",
    ).hexdigest()

    assert first == second == expected


@pytest.mark.parametrize(
    ("channel_id", "message_id", "key"),
    [
        ("1002", MESSAGE_ID, HMAC_KEY),
        (CHANNEL_ID, SECOND_MESSAGE_ID, HMAC_KEY),
        (CHANNEL_ID, MESSAGE_ID, SECOND_KEY),
    ],
)
def test_hmac_separation(
    channel_id: str,
    message_id: str,
    key: bytes,
) -> None:
    original = chat.pseudonymize_message_id(
        CHANNEL_ID,
        MESSAGE_ID,
        HMAC_KEY,
    )

    changed = chat.pseudonymize_message_id(
        channel_id,
        message_id,
        key,
    )

    assert original != changed


def test_short_hmac_key_rejected() -> None:
    with pytest.raises(ValueError):
        chat.pseudonymize_message_id(
            CHANNEL_ID,
            MESSAGE_ID,
            b"a" * 31,
        )


@pytest.mark.parametrize(
    "message_id",
    ["", "invalid-uuid", "123456"],
)
def test_invalid_message_id(message_id: str) -> None:
    with pytest.raises(chat.ChatExtractionError):
        chat.pseudonymize_message_id(
            CHANNEL_ID,
            message_id,
            HMAC_KEY,
        )


@pytest.mark.parametrize(
    "channel_id",
    ["", "invalid", "１２３"],
)
def test_invalid_channel_id(channel_id: str) -> None:
    with pytest.raises(chat.ChatExtractionError):
        chat.pseudonymize_message_id(
            channel_id,
            MESSAGE_ID,
            HMAC_KEY,
        )


def test_non_notification_rejected(
    payload: dict[str, Any],
) -> None:
    with pytest.raises(chat.ChatExtractionError):
        extract(payload, message_type="session_keepalive")


@pytest.mark.parametrize(
    "field",
    ["subscription", "event"],
)
def test_invalid_envelope(
    payload: dict[str, Any],
    field: str,
) -> None:
    payload[field] = None

    with pytest.raises(chat.ChatExtractionError):
        extract(payload)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("type", "channel.chat.message_delete"),
        ("version", "2"),
        ("status", "revoked"),
        ("condition", None),
    ],
)
def test_invalid_subscription(
    payload: dict[str, Any],
    field: str,
    value: object,
) -> None:
    payload["subscription"][field] = value

    with pytest.raises(chat.ChatExtractionError):
        extract(payload)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("broadcaster_user_id", "9999"),
        ("broadcaster_user_id", "1002"),
        ("message_id", None),
        ("message_id", "invalid-uuid"),
        ("message", None),
        ("source_broadcaster_user_id", 123),
    ],
)
def test_invalid_chat_event(
    payload: dict[str, Any],
    field: str,
    value: object,
) -> None:
    payload["event"][field] = value

    with pytest.raises(chat.ChatExtractionError):
        extract(payload)


@pytest.mark.parametrize(
    "text",
    [
        None,
        123,
        "a" * (chat.MAX_TEXT_LENGTH + 1),
    ],
)
def test_invalid_message_text(
    payload: dict[str, Any],
    text: object,
) -> None:
    payload["event"]["message"]["text"] = text

    with pytest.raises(chat.ChatExtractionError):
        extract(payload)


@pytest.mark.parametrize(
    ("source_channel", "accepted"),
    [
        (None, True),
        ("1001", True),
        ("1002", False),
    ],
)
def test_shared_chat(
    payload: dict[str, Any],
    source_channel: str | None,
    accepted: bool,
) -> None:
    payload["event"]["source_broadcaster_user_id"] = source_channel

    result = extract(payload)

    assert (result is not None) == accepted


@pytest.mark.parametrize(
    "text",
    ["", "a" * chat.MAX_TEXT_LENGTH],
)
def test_message_length_boundaries(
    payload: dict[str, Any],
    text: str,
) -> None:
    payload["event"]["message"]["text"] = text

    result = extract(payload)

    assert result is not None
    assert result.text == text


def test_native_emote_extraction(
    payload: dict[str, Any],
) -> None:
    payload["event"]["message"] = {
        "text": "WW Kappa",
        "fragments": [
            {
                "type": "text",
                "text": "WW ",
            },
            {
                "type": "emote",
                "text": "Kappa",
                "emote": {
                    "id": "25",
                    "owner_id": "unused-owner-id",
                    "emote_set_id": "0",
                },
            },
        ],
    }

    result = extract(payload)

    assert result is not None

    assert result.fragments == (
        chat.ChatFragment("text", "WW "),
        chat.ChatFragment("emote", "Kappa", "25"),
    )

    assert "Kappa" not in repr(result)
    assert "unused-owner-id" not in repr(result.fragments)


def test_missing_fragments() -> None:
    assert chat.extract_chat_fragments(None, "WW") == ()


def test_mismatched_fragments() -> None:
    result = chat.extract_chat_fragments(
        [{"type": "text", "text": "different"}],
        "original",
    )

    assert result == (chat.ChatFragment("opaque"),)


@pytest.mark.parametrize(
    "emote_id",
    [None, "", "../invalid", 25, "a" * 129],
)
def test_invalid_emote_identifier(
    emote_id: object,
) -> None:
    result = chat.extract_chat_fragments(
        [
            {
                "type": "emote",
                "text": "Kappa",
                "emote": {"id": emote_id},
            }
        ],
        "Kappa",
    )

    assert result == (chat.ChatFragment("opaque"),)


@pytest.mark.parametrize(
    "kind",
    ["mention", "cheermote", "gif", "unknown"],
)
def test_unsupported_fragment(kind: str) -> None:
    result = chat.extract_chat_fragments(
        [
            {
                "type": kind,
                "text": "example",
            }
        ],
        "example",
    )

    assert result == (chat.ChatFragment("opaque"),)


def test_repeated_emotes() -> None:
    fragment = {
        "type": "emote",
        "text": "Kappa",
        "emote": {"id": "25"},
    }

    result = chat.extract_chat_fragments(
        [
            fragment,
            {"type": "text", "text": " "},
            fragment,
        ],
        "Kappa Kappa",
    )

    assert result == (
        chat.ChatFragment("emote", "Kappa", "25"),
        chat.ChatFragment("text", " "),
        chat.ChatFragment("emote", "Kappa", "25"),
    )


def test_modern_twitch_emote_identifier() -> None:
    result = chat.extract_chat_fragments(
        [
            {
                "type": "emote",
                "text": "Example",
                "emote": {
                    "id": "emotesv2_abc123",
                },
            }
        ],
        "Example",
    )

    assert result[0].emote_id == "emotesv2_abc123"
