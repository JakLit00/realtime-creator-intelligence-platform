import hmac
import re
from dataclasses import dataclass, field
from typing import Literal
from uuid import UUID

from src.ingestion.eventsub import EventSubFrame

CHAT_MESSAGE_TYPE = "channel.chat.message"
MAX_TEXT_LENGTH = 4096
MIN_HMAC_KEY_LENGTH = 32


class ChatExtractionError(RuntimeError):
    pass


@dataclass(frozen=True)
class ChatFragment:
    kind: Literal["text", "emote", "opaque"]
    text: str = field(default="", repr=False)
    emote_id: str | None = None


@dataclass(frozen=True)
class ChatMessage:
    event_id: str
    channel_id: str
    event_time: str
    text: str = field(repr=False)
    fragments: tuple[ChatFragment, ...] = field(
        default=(),
        repr=False,
    )


def extract_chat_fragments(
    raw: object,
    expected_text: str,
) -> tuple[ChatFragment, ...]:
    if raw is None or raw == []:
        return ()

    fallback = (ChatFragment(kind="opaque"),)

    if not isinstance(raw, list) or len(raw) > MAX_TEXT_LENGTH:
        return fallback

    fragments: list[ChatFragment] = []
    text_parts: list[str] = []
    total_length = 0

    for record in raw:
        if not isinstance(record, dict):
            return fallback

        text = record.get("text")

        if not isinstance(text, str):
            return fallback

        total_length += len(text)

        if total_length > MAX_TEXT_LENGTH:
            return fallback

        text_parts.append(text)

        kind = record.get("type")

        if kind == "text":
            fragments.append(ChatFragment(kind="text", text=text))

        elif kind == "emote":
            emote = record.get("emote")

            emote_id = emote.get("id") if isinstance(emote, dict) else None

            if (
                isinstance(emote_id, str)
                and re.fullmatch(
                    r"[A-Za-z0-9_-]{1,128}",
                    emote_id,
                )
                and text
            ):
                fragments.append(
                    ChatFragment(
                        kind="emote",
                        text=text,
                        emote_id=emote_id,
                    )
                )
            else:
                fragments.append(ChatFragment(kind="opaque"))

        else:
            fragments.append(ChatFragment(kind="opaque"))

    if "".join(text_parts) != expected_text:
        return fallback

    return tuple(fragments)


def pseudonymize_message_id(
    channel_id: str,
    message_id: str,
    key: bytes,
) -> str:
    if len(key) < MIN_HMAC_KEY_LENGTH:
        raise ValueError("Invalid HMAC key length.")

    if not channel_id.isascii() or not channel_id.isdecimal():
        raise ChatExtractionError("Invalid channel identifier.")

    try:
        normalized_id = str(UUID(message_id))
    except (ValueError, AttributeError, TypeError):
        raise ChatExtractionError("Invalid chat message identifier.") from None

    value = f"{channel_id}:{normalized_id}".encode()

    return hmac.digest(key, value, "sha256").hex()


def extract_chat_message(
    frame: EventSubFrame,
    allowed_channel_ids: frozenset[str],
    hmac_key: bytes,
) -> ChatMessage | None:
    if frame.message_type != "notification":
        raise ChatExtractionError("Expected EventSub notification.")

    subscription = frame.payload.get("subscription")
    event = frame.payload.get("event")

    if not isinstance(subscription, dict):
        raise ChatExtractionError("Invalid subscription.")

    if not isinstance(event, dict):
        raise ChatExtractionError("Invalid chat event.")

    if (
        subscription.get("type") != CHAT_MESSAGE_TYPE
        or subscription.get("version") != "1"
        or subscription.get("status") != "enabled"
    ):
        raise ChatExtractionError("Unexpected chat subscription.")

    condition = subscription.get("condition")

    if not isinstance(condition, dict):
        raise ChatExtractionError("Invalid subscription condition.")

    channel_id = event.get("broadcaster_user_id")

    if (
        not isinstance(channel_id, str)
        or channel_id not in allowed_channel_ids
        or channel_id != condition.get("broadcaster_user_id")
    ):
        raise ChatExtractionError("Unexpected chat channel.")

    source_channel_id = event.get("source_broadcaster_user_id")

    if source_channel_id is not None:
        if not isinstance(source_channel_id, str):
            raise ChatExtractionError("Invalid shared chat source.")

        if source_channel_id != channel_id:
            return None

    message_id = event.get("message_id")
    message = event.get("message")

    if not isinstance(message_id, str):
        raise ChatExtractionError("Invalid chat message identifier.")

    if not isinstance(message, dict):
        raise ChatExtractionError("Invalid chat message structure.")

    text = message.get("text")

    if not isinstance(text, str) or len(text) > MAX_TEXT_LENGTH:
        raise ChatExtractionError("Invalid chat message text.")

    event_id = pseudonymize_message_id(
        channel_id,
        message_id,
        hmac_key,
    )

    return ChatMessage(
        event_id=event_id,
        channel_id=channel_id,
        event_time=frame.timestamp,
        text=text,
        fragments=extract_chat_fragments(
            message.get("fragments"),
            text,
        ),
    )
