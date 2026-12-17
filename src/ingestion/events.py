from dataclasses import dataclass
from datetime import datetime
from typing import Any
from uuid import uuid4

from src.common.validation import validate_event
from src.ingestion.chat import ChatMessage
from src.ingestion.helix import LiveStream
from src.ingestion.source_health import utc_timestamp
from src.nlp.farewell import is_farewell


@dataclass(frozen=True)
class Classification:
    intent: str
    topic: str | None
    confidence: float | None
    model_version: str | None


def build_chat_signal(
    message: ChatMessage,
    classification: Classification,
    ingested_at: datetime,
    *,
    stream_id: str | None = None,
    source: str = "twitch",
) -> dict[str, Any]:
    event = {
        "schema_version": 1,
        "event_id": message.event_id,
        "event_type": "chat.signal",
        "event_time": message.event_time,
        "ingested_at": utc_timestamp(ingested_at),
        "source": source,
        "channel_id": message.channel_id,
        "stream_id": stream_id,
        "payload": {
            "intent": classification.intent,
            "topic": classification.topic,
            "confidence": classification.confidence,
            "model_version": classification.model_version,
            "farewell": is_farewell(message.text),
        },
    }

    validate_event(
        event,
        expected_event_type="chat.signal",
    )

    return event


def build_stream_snapshot(
    stream: LiveStream,
    observed_at: datetime,
    *,
    source: str = "twitch",
) -> dict[str, Any]:
    timestamp = utc_timestamp(observed_at)

    event = {
        "schema_version": 1,
        "event_id": uuid4().hex,
        "event_type": "stream.snapshot",
        "event_time": timestamp,
        "ingested_at": timestamp,
        "source": source,
        "channel_id": stream.channel_id,
        "stream_id": stream.stream_id,
        "payload": {
            "status": "ONLINE",
            "category_id": stream.category_id,
            "viewer_count": stream.viewer_count,
            "started_at": stream.started_at,
        },
    }

    validate_event(
        event,
        expected_event_type="stream.snapshot",
    )

    return event


def build_offline_snapshot(
    channel_id: str,
    observed_at: datetime,
    *,
    source: str = "twitch",
) -> dict[str, Any]:
    timestamp = utc_timestamp(observed_at)

    event = {
        "schema_version": 1,
        "event_id": uuid4().hex,
        "event_type": "stream.snapshot",
        "event_time": timestamp,
        "ingested_at": timestamp,
        "source": source,
        "channel_id": channel_id,
        "stream_id": None,
        "payload": {
            "status": "OFFLINE",
            "category_id": None,
            "viewer_count": None,
            "started_at": None,
        },
    }

    validate_event(
        event,
        expected_event_type="stream.snapshot",
    )

    return event
