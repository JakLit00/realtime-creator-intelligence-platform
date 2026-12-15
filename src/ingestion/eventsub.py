import json
import logging
from dataclasses import dataclass, field
from datetime import datetime
from typing import Any
from urllib.parse import urlsplit

from websockets.exceptions import WebSocketException
from websockets.sync.client import ClientConnection, connect

EVENTSUB_URL = "wss://eventsub.wss.twitch.tv/ws?keepalive_timeout_seconds=30"

CONNECTION_TIMEOUT = 10
MAX_MESSAGE_SIZE = 256 * 1024

MESSAGE_TYPES = frozenset(
    {
        "session_welcome",
        "session_keepalive",
        "notification",
        "session_reconnect",
        "revocation",
    }
)

TRANSPORT_LOGGER = logging.Logger(
    "eventsub.transport",
    level=logging.CRITICAL + 1,
)


class EventSubError(RuntimeError):
    pass


class EventSubTimeout(EventSubError):
    pass


class EventSubDisconnected(EventSubError):
    pass


@dataclass(frozen=True)
class EventSubFrame:
    message_id: str
    message_type: str
    timestamp: str
    payload: dict[str, Any] = field(repr=False)


@dataclass(frozen=True)
class EventSubSession:
    session_id: str = field(repr=False)
    keepalive_timeout: int


def parse_frame(raw: str) -> EventSubFrame:
    try:
        message = json.loads(raw)
    except (ValueError, TypeError):
        raise EventSubError("Invalid EventSub JSON.") from None

    if not isinstance(message, dict):
        raise EventSubError("Invalid EventSub message.")

    metadata = message.get("metadata")
    payload = message.get("payload")

    if not isinstance(metadata, dict) or not isinstance(payload, dict):
        raise EventSubError("Invalid EventSub envelope.")

    message_id = metadata.get("message_id")
    message_type = metadata.get("message_type")
    timestamp = metadata.get("message_timestamp")

    if not isinstance(message_id, str) or not message_id:
        raise EventSubError("Invalid EventSub message ID.")

    if not isinstance(message_type, str) or message_type not in MESSAGE_TYPES:
        raise EventSubError("Unsupported EventSub message type.")

    if not isinstance(timestamp, str) or "T" not in timestamp or not timestamp.endswith("Z"):
        raise EventSubError("Invalid EventSub timestamp.")

    try:
        datetime.fromisoformat(timestamp)
    except ValueError:
        raise EventSubError("Invalid EventSub timestamp.") from None

    return EventSubFrame(
        message_id=message_id,
        message_type=message_type,
        timestamp=timestamp,
        payload=payload,
    )


def parse_welcome(frame: EventSubFrame) -> EventSubSession:
    if frame.message_type != "session_welcome":
        raise EventSubError("Expected EventSub welcome message.")

    session = frame.payload.get("session")

    if not isinstance(session, dict):
        raise EventSubError("Invalid EventSub session.")

    session_id = session.get("id")
    keepalive = session.get("keepalive_timeout_seconds")

    if (
        not isinstance(session_id, str)
        or not session_id
        or session.get("status") != "connected"
        or type(keepalive) is not int
        or not 10 <= keepalive <= 600
    ):
        raise EventSubError("Invalid EventSub session.")

    return EventSubSession(
        session_id=session_id,
        keepalive_timeout=keepalive,
    )


def open_connection(
    url: str = EVENTSUB_URL,
) -> ClientConnection:
    try:
        return connect(
            url,
            open_timeout=CONNECTION_TIMEOUT,
            close_timeout=5,
            ping_interval=None,
            max_size=MAX_MESSAGE_SIZE,
            max_queue=16,
            compression=None,
            proxy=False,
            logger=TRANSPORT_LOGGER,
        )
    except (OSError, WebSocketException):
        raise EventSubDisconnected("EventSub connection failed.") from None


def receive_frame(
    connection: ClientConnection,
    timeout: float,
) -> EventSubFrame:
    try:
        raw = connection.recv(timeout=timeout)

    except TimeoutError:
        raise EventSubTimeout("EventSub receive timeout.") from None

    except (OSError, WebSocketException):
        raise EventSubDisconnected("EventSub connection lost.") from None

    if not isinstance(raw, str):
        raise EventSubError("Expected EventSub text frame.")

    return parse_frame(raw)


def parse_reconnect_url(
    frame: EventSubFrame,
    expected_session_id: str,
) -> str:
    if frame.message_type != "session_reconnect":
        raise EventSubError("Expected reconnect message.")

    session = frame.payload.get("session")

    if not isinstance(session, dict):
        raise EventSubError("Invalid reconnect session.")

    if session.get("id") != expected_session_id or session.get("status") != "reconnecting":
        raise EventSubError("Reconnect session mismatch.")

    url = session.get("reconnect_url")

    if not isinstance(url, str) or not url:
        raise EventSubError("Missing reconnect URL.")

    try:
        parsed = urlsplit(url)

        valid = (
            parsed.scheme == "wss"
            and parsed.hostname == "eventsub.wss.twitch.tv"
            and parsed.port in {None, 443}
            and parsed.username is None
            and parsed.password is None
            and not parsed.fragment
        )

    except ValueError:
        raise EventSubError("Invalid reconnect URL.") from None

    if not valid:
        raise EventSubError("Untrusted reconnect URL.")

    return url
