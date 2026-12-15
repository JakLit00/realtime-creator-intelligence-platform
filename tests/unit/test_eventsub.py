import json
from unittest.mock import Mock

import pytest
from websockets.exceptions import WebSocketException

from src.ingestion import eventsub

TIMESTAMP = "2026-12-15T17:00:00.123456789Z"


def message(
    message_type: str = "session_keepalive",
    payload: dict | None = None,
) -> dict:
    return {
        "metadata": {
            "message_id": "test-message-id",
            "message_type": message_type,
            "message_timestamp": TIMESTAMP,
        },
        "payload": payload if payload is not None else {},
    }


def welcome_payload(**overrides: object) -> dict:
    session = {
        "id": "test-session-id",
        "status": "connected",
        "keepalive_timeout_seconds": 30,
        "reconnect_url": None,
        "connected_at": TIMESTAMP,
    }

    session.update(overrides)

    return {"session": session}


@pytest.fixture(autouse=True)
def connection_mock(monkeypatch: pytest.MonkeyPatch) -> Mock:
    mock = Mock(side_effect=AssertionError("Network access forbidden"))

    monkeypatch.setattr(eventsub, "connect", mock)

    return mock


@pytest.mark.parametrize(
    "message_type",
    [
        "session_welcome",
        "session_keepalive",
        "notification",
        "session_reconnect",
        "revocation",
    ],
)
def test_supported_message_types(message_type: str) -> None:
    frame = eventsub.parse_frame(json.dumps(message(message_type)))

    assert frame.message_type == message_type
    assert frame.message_id == "test-message-id"
    assert frame.timestamp == TIMESTAMP


@pytest.mark.parametrize(
    "raw",
    [
        "invalid-json",
        "null",
        "[]",
        "{}",
        json.dumps({"metadata": [], "payload": {}}),
        json.dumps({"metadata": {}, "payload": []}),
    ],
)
def test_invalid_envelope(raw: str) -> None:
    with pytest.raises(eventsub.EventSubError):
        eventsub.parse_frame(raw)


@pytest.mark.parametrize(
    ("key", "value"),
    [
        ("message_id", ""),
        ("message_id", 123),
        ("message_type", "unknown"),
        ("message_type", None),
        ("message_timestamp", ""),
        ("message_timestamp", "2026-12-15"),
        ("message_timestamp", "2026-12-15T17:00:00"),
        ("message_timestamp", "2026-99-99T17:00:00Z"),
    ],
)
def test_invalid_metadata(key: str, value: object) -> None:
    record = message()
    record["metadata"][key] = value

    with pytest.raises(eventsub.EventSubError):
        eventsub.parse_frame(json.dumps(record))


@pytest.mark.parametrize("keepalive", [10, 30, 600])
def test_valid_welcome(keepalive: int) -> None:
    frame = eventsub.parse_frame(
        json.dumps(
            message(
                "session_welcome",
                welcome_payload(keepalive_timeout_seconds=keepalive),
            )
        )
    )

    session = eventsub.parse_welcome(frame)

    assert session.session_id == "test-session-id"
    assert session.keepalive_timeout == keepalive


@pytest.mark.parametrize(
    "overrides",
    [
        {"id": ""},
        {"id": None},
        {"status": "disconnected"},
        {"keepalive_timeout_seconds": 9},
        {"keepalive_timeout_seconds": 601},
        {"keepalive_timeout_seconds": True},
        {"keepalive_timeout_seconds": "30"},
        {"keepalive_timeout_seconds": None},
    ],
)
def test_invalid_welcome(overrides: dict) -> None:
    frame = eventsub.parse_frame(
        json.dumps(
            message(
                "session_welcome",
                welcome_payload(**overrides),
            )
        )
    )

    with pytest.raises(eventsub.EventSubError):
        eventsub.parse_welcome(frame)


def test_missing_session() -> None:
    frame = eventsub.parse_frame(json.dumps(message("session_welcome")))

    with pytest.raises(eventsub.EventSubError):
        eventsub.parse_welcome(frame)


def test_unexpected_welcome_type() -> None:
    frame = eventsub.parse_frame(json.dumps(message()))

    with pytest.raises(eventsub.EventSubError):
        eventsub.parse_welcome(frame)


def test_connection_parameters(
    connection_mock: Mock,
) -> None:
    connection_mock.side_effect = None
    connection = Mock()
    connection_mock.return_value = connection

    assert eventsub.open_connection() is connection

    args = connection_mock.call_args.args
    kwargs = connection_mock.call_args.kwargs

    assert args == (eventsub.EVENTSUB_URL,)
    assert kwargs["open_timeout"] == 10
    assert kwargs["close_timeout"] == 5
    assert kwargs["ping_interval"] is None
    assert kwargs["max_size"] == 256 * 1024
    assert kwargs["max_queue"] == 16
    assert kwargs["compression"] is None
    assert kwargs["proxy"] is False
    assert kwargs["logger"] is eventsub.TRANSPORT_LOGGER


@pytest.mark.parametrize(
    "error",
    [
        OSError("Synthetic connection error"),
        WebSocketException("Synthetic protocol error"),
    ],
)
def test_connection_failure(
    connection_mock: Mock,
    error: Exception,
) -> None:
    connection_mock.side_effect = error

    with pytest.raises(eventsub.EventSubDisconnected):
        eventsub.open_connection()


def test_receive_frame() -> None:
    connection = Mock()
    connection.recv.return_value = json.dumps(message())

    frame = eventsub.receive_frame(connection, timeout=30)

    assert frame.message_type == "session_keepalive"

    connection.recv.assert_called_once_with(timeout=30)


def test_receive_timeout() -> None:
    connection = Mock()
    connection.recv.side_effect = TimeoutError()

    with pytest.raises(eventsub.EventSubTimeout):
        eventsub.receive_frame(connection, timeout=30)


@pytest.mark.parametrize(
    "error",
    [
        OSError("Synthetic connection error"),
        WebSocketException("Synthetic protocol error"),
    ],
)
def test_receive_disconnection(error: Exception) -> None:
    connection = Mock()
    connection.recv.side_effect = error

    with pytest.raises(eventsub.EventSubDisconnected):
        eventsub.receive_frame(connection, timeout=30)


def test_binary_frame_rejected() -> None:
    connection = Mock()
    connection.recv.return_value = b"binary-data"

    with pytest.raises(eventsub.EventSubError):
        eventsub.receive_frame(connection, timeout=30)


def test_sensitive_payload_not_in_repr() -> None:
    frame = eventsub.parse_frame(
        json.dumps(
            message(
                "notification",
                {"message": "synthetic-private-content"},
            )
        )
    )

    assert "synthetic-private-content" not in repr(frame)


def test_session_id_not_in_repr() -> None:
    frame = eventsub.parse_frame(json.dumps(message("session_welcome", welcome_payload())))

    session = eventsub.parse_welcome(frame)

    assert "test-session-id" not in repr(session)


@pytest.mark.parametrize(
    "url",
    [
        "wss://eventsub.wss.twitch.tv/ws?token=test",
        "wss://eventsub.wss.twitch.tv:443/?token=test",
    ],
)
def test_valid_reconnect_url(url: str) -> None:
    frame = eventsub.parse_frame(
        json.dumps(
            message(
                "session_reconnect",
                {
                    "session": {
                        "id": "test-session-id",
                        "status": "reconnecting",
                        "reconnect_url": url,
                    }
                },
            )
        )
    )

    assert (
        eventsub.parse_reconnect_url(
            frame,
            "test-session-id",
        )
        == url
    )


@pytest.mark.parametrize(
    "url",
    [
        None,
        "",
        "ws://eventsub.wss.twitch.tv/ws",
        "wss://example.com/ws",
        "wss://eventsub.wss.twitch.tv:8080/ws",
        "wss://eventsub.wss.twitch.tv:invalid/ws",
        "wss://user@eventsub.wss.twitch.tv/ws",
        "wss://eventsub.wss.twitch.tv/ws#fragment",
    ],
)
def test_untrusted_reconnect_url(
    url: str | None,
) -> None:
    frame = eventsub.parse_frame(
        json.dumps(
            message(
                "session_reconnect",
                {
                    "session": {
                        "id": "test-session-id",
                        "status": "reconnecting",
                        "reconnect_url": url,
                    }
                },
            )
        )
    )

    with pytest.raises(eventsub.EventSubError):
        eventsub.parse_reconnect_url(
            frame,
            "test-session-id",
        )


@pytest.mark.parametrize(
    "session",
    [
        None,
        {
            "id": "wrong-session",
            "status": "reconnecting",
        },
        {
            "id": "test-session-id",
            "status": "connected",
        },
    ],
)
def test_invalid_reconnect_session(
    session: dict | None,
) -> None:
    frame = eventsub.parse_frame(
        json.dumps(
            message(
                "session_reconnect",
                {"session": session},
            )
        )
    )

    with pytest.raises(eventsub.EventSubError):
        eventsub.parse_reconnect_url(
            frame,
            "test-session-id",
        )


def test_invalid_reconnect_message_type() -> None:
    frame = eventsub.parse_frame(json.dumps(message("session_keepalive")))

    with pytest.raises(eventsub.EventSubError):
        eventsub.parse_reconnect_url(
            frame,
            "test-session-id",
        )
