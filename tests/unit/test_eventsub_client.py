from typing import Any
from unittest.mock import MagicMock, Mock

import pytest

from src.ingestion import eventsub_client as client_module
from src.ingestion.chat import (
    ChatMessage,
    pseudonymize_message_id,
)
from src.ingestion.eventsub import (
    EventSubError,
    EventSubFrame,
    EventSubSession,
)
from src.ingestion.subscriptions import (
    CHAT_SUBSCRIPTION_TYPES,
    Subscription,
    SubscriptionError,
)
from src.ingestion.token_manager import TokenManager, TokenSession

CHANNEL_ID = "1001"
USER_ID = "2001"
SESSION_ID = "test-session"
MESSAGE_ID = "550e8400-e29b-41d4-a716-446655440000"
TIMESTAMP = "2026-12-15T17:00:00Z"
HMAC_KEY = b"a" * 32


def frame(
    message_type: str,
    payload: dict[str, Any] | None = None,
) -> EventSubFrame:
    return EventSubFrame(
        message_id="test-frame-id",
        message_type=message_type,
        timestamp=TIMESTAMP,
        payload=payload or {},
    )


def welcome() -> EventSubFrame:
    return frame(
        "session_welcome",
        {
            "session": {
                "id": SESSION_ID,
                "status": "connected",
                "keepalive_timeout_seconds": 30,
            }
        },
    )


def subscription_id(
    subscription_type: str,
    channel_id: str = CHANNEL_ID,
) -> str:
    return f"{channel_id}:{subscription_type}"


def notification(
    subscription_type: str = "channel.chat.message",
) -> EventSubFrame:
    return frame(
        "notification",
        {
            "subscription": {
                "id": subscription_id(subscription_type),
                "type": subscription_type,
                "version": "1",
                "status": "enabled",
                "condition": {
                    "broadcaster_user_id": CHANNEL_ID,
                    "user_id": USER_ID,
                },
                "transport": {
                    "method": "websocket",
                    "session_id": SESSION_ID,
                },
            },
            "event": {
                "broadcaster_user_id": CHANNEL_ID,
                "message_id": MESSAGE_ID,
                "message": {"text": "Synthetic test message"},
                "chatter_user_id": "synthetic-viewer",
                "target_user_id": "synthetic-target",
            },
        },
    )


@pytest.fixture
def manager() -> Mock:
    manager = Mock(spec=TokenManager)

    manager.get_session.return_value = TokenSession(
        access_token="test-token",
        user_id=USER_ID,
    )

    return manager


@pytest.fixture
def client(manager: Mock) -> client_module.EventSubClient:
    return client_module.EventSubClient(
        manager,
        [CHANNEL_ID],
        HMAC_KEY,
    )


@pytest.fixture
def connection() -> MagicMock:
    connection = MagicMock()
    connection.__enter__.return_value = connection

    return connection


@pytest.fixture(autouse=True)
def transport(
    monkeypatch: pytest.MonkeyPatch,
    connection: MagicMock,
) -> tuple[Mock, Mock]:
    opener = Mock(return_value=connection)
    receiver = Mock(return_value=welcome())

    monkeypatch.setattr(
        client_module,
        "open_connection",
        opener,
    )
    monkeypatch.setattr(
        client_module,
        "receive_frame",
        receiver,
    )

    return opener, receiver


@pytest.fixture(autouse=True)
def registration(
    monkeypatch: pytest.MonkeyPatch,
) -> Mock:
    def create(
        subscription_type: str,
        channel_id: str,
        session_id: str,
    ) -> Subscription:
        assert session_id == SESSION_ID

        return Subscription(
            subscription_id=subscription_id(
                subscription_type,
                channel_id,
            ),
            subscription_type=subscription_type,
            channel_id=channel_id,
            cost=0,
        )

    mock = Mock(side_effect=create)

    monkeypatch.setattr(
        client_module.SubscriptionClient,
        "create_subscription",
        mock,
    )

    return mock


@pytest.fixture
def active(
    connection: MagicMock,
) -> client_module.ActiveSession:
    subscriptions = {
        subscription_id(kind): Subscription(
            subscription_id=subscription_id(kind),
            subscription_type=kind,
            channel_id=CHANNEL_ID,
            cost=0,
        )
        for kind in CHAT_SUBSCRIPTION_TYPES
    }

    return client_module.ActiveSession(
        connection=connection,
        session=EventSubSession(
            session_id=SESSION_ID,
            keepalive_timeout=30,
        ),
        subscriptions=subscriptions,
        user_id=USER_ID,
    )


@pytest.mark.parametrize(
    ("channels", "key"),
    [
        ([], HMAC_KEY),
        ([str(i) for i in range(16)], HMAC_KEY),
        (["invalid"], HMAC_KEY),
        (["１２３"], HMAC_KEY),
        ([""], HMAC_KEY),
        ([CHANNEL_ID, CHANNEL_ID], HMAC_KEY),
        ([CHANNEL_ID], b"short"),
    ],
)
def test_invalid_configuration(
    manager: Mock,
    channels: list[str],
    key: bytes,
) -> None:
    with pytest.raises(ValueError):
        client_module.EventSubClient(
            manager,
            channels,
            key,
        )


def test_open_session(
    client: client_module.EventSubClient,
    manager: Mock,
    connection: MagicMock,
    registration: Mock,
) -> None:
    with client.open_session() as active:
        assert active.session.session_id == SESSION_ID
        assert active.user_id == USER_ID
        assert active.connection is connection
        assert len(active.subscriptions) == 4

    manager.get_session.assert_called_once()
    assert registration.call_count == 4

    connection.__exit__.assert_called_once()


def test_registration_failure_closes_connection(
    client: client_module.EventSubClient,
    connection: MagicMock,
    registration: Mock,
) -> None:
    registration.side_effect = SubscriptionError("Synthetic registration failure.")

    with pytest.raises(SubscriptionError):
        with client.open_session():
            pytest.fail("Invalid session opened.")

    connection.__exit__.assert_called_once()


def test_duplicate_subscription_rejected(
    client: client_module.EventSubClient,
    registration: Mock,
    connection: MagicMock,
) -> None:
    registration.side_effect = None
    registration.return_value = Subscription(
        subscription_id="duplicate",
        subscription_type="channel.chat.message",
        channel_id=CHANNEL_ID,
        cost=0,
    )

    with pytest.raises(
        EventSubError,
        match="Duplicate subscription identifier",
    ):
        with client.open_session():
            pytest.fail("Invalid session opened.")

    connection.__exit__.assert_called_once()


def test_invalid_welcome_closes_connection(
    client: client_module.EventSubClient,
    transport: tuple[Mock, Mock],
    connection: MagicMock,
    registration: Mock,
) -> None:
    _, receiver = transport

    receiver.return_value = frame("session_keepalive")

    with pytest.raises(EventSubError):
        with client.open_session():
            pytest.fail("Invalid session opened.")

    registration.assert_not_called()
    connection.__exit__.assert_called_once()


def test_chat_notification(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
) -> None:
    _, receiver = transport

    receiver.return_value = notification()

    result = client.receive(active)

    assert isinstance(result, ChatMessage)
    assert result.channel_id == CHANNEL_ID
    assert result.text == "Synthetic test message"

    assert result.event_id == pseudonymize_message_id(
        CHANNEL_ID,
        MESSAGE_ID,
        HMAC_KEY,
    )

    assert "synthetic-viewer" not in repr(result)

    receiver.assert_called_once_with(
        active.connection,
        timeout=32,
    )


def test_shared_chat_ignored(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
) -> None:
    _, receiver = transport
    message = notification()

    message.payload["event"]["source_broadcaster_user_id"] = "9999"

    receiver.return_value = message

    assert client.receive(active) is None


@pytest.mark.parametrize(
    "subscription_type",
    [
        "channel.chat.message_delete",
        "channel.chat.clear",
        "channel.chat.clear_user_messages",
    ],
)
def test_moderation_notice(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
    subscription_type: str,
) -> None:
    _, receiver = transport

    receiver.return_value = notification(subscription_type)

    result = client.receive(active)

    assert isinstance(
        result,
        client_module.ModerationNotice,
    )

    assert result.channel_id == CHANNEL_ID
    assert result.event_type == subscription_type
    assert result.event_time == TIMESTAMP

    if subscription_type == "channel.chat.message_delete":
        assert result.target_event_id == (
            pseudonymize_message_id(
                CHANNEL_ID,
                MESSAGE_ID,
                HMAC_KEY,
            )
        )
    else:
        assert result.target_event_id is None

    assert "synthetic-target" not in repr(result)
    assert MESSAGE_ID not in repr(result)


def test_keepalive(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
) -> None:
    _, receiver = transport
    receiver.return_value = frame("session_keepalive")

    assert client.receive(active) is None


def test_reconnect_forwarded(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
) -> None:
    _, receiver = transport

    reconnect = frame(
        "session_reconnect",
        {"session": {"reconnect_url": ("wss://eventsub.wss.twitch.tv/ws")}},
    )

    receiver.return_value = reconnect

    assert client.receive(active) is reconnect


def test_revocation(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
) -> None:
    _, receiver = transport

    payload = notification().payload
    payload["subscription"]["status"] = "authorization_revoked"
    payload.pop("event")

    receiver.return_value = frame(
        "revocation",
        payload,
    )

    with pytest.raises(client_module.SubscriptionRevoked):
        client.receive(active)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("id", "unknown-subscription"),
        ("id", None),
        ("type", "unknown"),
        ("version", "2"),
        ("status", "revoked"),
        ("condition", {}),
        ("transport", {}),
        (
            "transport",
            {
                "method": "websocket",
                "session_id": "wrong-session",
            },
        ),
    ],
)
def test_invalid_subscription_metadata(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
    field: str,
    value: object,
) -> None:
    _, receiver = transport

    message = notification()
    message.payload["subscription"][field] = value

    receiver.return_value = message

    with pytest.raises(EventSubError):
        client.receive(active)


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("broadcaster_user_id", "9999"),
        ("message_id", None),
    ],
)
def test_invalid_moderation_event(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
    field: str,
    value: object,
) -> None:
    _, receiver = transport

    message = notification("channel.chat.message_delete")

    message.payload["event"][field] = value

    receiver.return_value = message

    with pytest.raises(EventSubError):
        client.receive(active)


def test_unexpected_frame(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
) -> None:
    _, receiver = transport

    receiver.return_value = welcome()

    with pytest.raises(EventSubError):
        client.receive(active)


RECONNECT_URL = "wss://eventsub.wss.twitch.tv/ws?token=test"

NEW_SESSION_ID = "replacement-session"


def reconnect_message(
    url: str = RECONNECT_URL,
) -> EventSubFrame:
    return frame(
        "session_reconnect",
        {
            "session": {
                "id": SESSION_ID,
                "status": "reconnecting",
                "reconnect_url": url,
            }
        },
    )


def replacement_welcome() -> EventSubFrame:
    result = welcome()
    result.payload["session"]["id"] = NEW_SESSION_ID

    return result


@pytest.mark.parametrize(
    "disconnect_error",
    [
        client_module.EventSubTimeout,
        client_module.EventSubDisconnected,
    ],
)
def test_successful_reconnect(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
    registration: Mock,
    disconnect_error: type[Exception],
) -> None:
    opener, receiver = transport

    previous = active.connection
    replacement = MagicMock()
    original_subscriptions = active.subscriptions

    opener.return_value = replacement

    pending = iter(
        [
            notification(),
            disconnect_error("Synthetic disconnect."),
        ]
    )

    def receive(connection, timeout):
        if connection is replacement:
            previous.close.assert_not_called()
            return replacement_welcome()

        assert connection is previous
        assert timeout == 0

        result = next(pending)

        if isinstance(result, Exception):
            raise result

        return result

    receiver.side_effect = receive

    buffered = client.reconnect(
        active,
        reconnect_message(),
    )

    assert active.connection is replacement
    assert active.session.session_id == NEW_SESSION_ID
    assert active.subscriptions is original_subscriptions

    assert len(buffered) == 1
    assert isinstance(buffered[0], ChatMessage)

    opener.assert_called_once_with(RECONNECT_URL)
    previous.close.assert_called_once()
    replacement.close.assert_not_called()
    registration.assert_not_called()


@pytest.mark.parametrize(
    "invalid_response",
    [
        frame("session_keepalive"),
        client_module.EventSubTimeout("Synthetic welcome timeout."),
    ],
)
def test_failed_reconnect_closes_replacement(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
    invalid_response: EventSubFrame | Exception,
) -> None:
    opener, receiver = transport

    previous = active.connection
    replacement = MagicMock()

    opener.return_value = replacement

    if isinstance(invalid_response, Exception):
        receiver.side_effect = invalid_response
    else:
        receiver.return_value = invalid_response

    with pytest.raises(EventSubError):
        client.reconnect(
            active,
            reconnect_message(),
        )

    replacement.close.assert_called_once()
    previous.close.assert_not_called()

    assert active.connection is previous
    assert active.session.session_id == SESSION_ID


def test_reconnect_rejects_untrusted_url(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
) -> None:
    opener, _ = transport

    with pytest.raises(EventSubError):
        client.reconnect(
            active,
            reconnect_message("wss://example.com/ws"),
        )

    opener.assert_not_called()


def test_reconnect_connection_failure(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
) -> None:
    opener, _ = transport

    previous = active.connection

    opener.side_effect = client_module.EventSubDisconnected("Synthetic connection failure.")

    with pytest.raises(client_module.EventSubDisconnected):
        client.reconnect(
            active,
            reconnect_message(),
        )

    assert active.connection is previous
    previous.close.assert_not_called()


def test_reconnect_buffer_limit(
    client: client_module.EventSubClient,
    active: client_module.ActiveSession,
    transport: tuple[Mock, Mock],
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    opener, receiver = transport

    replacement = MagicMock()
    opener.return_value = replacement

    monkeypatch.setattr(
        client_module,
        "MAX_RECONNECT_BUFFER",
        2,
    )

    receiver.side_effect = [
        replacement_welcome(),
        notification(),
        notification(),
    ]

    with pytest.raises(
        EventSubError,
        match="Reconnect buffer limit exceeded",
    ):
        client.reconnect(
            active,
            reconnect_message(),
        )

    replacement.close.assert_called_once()


def test_replacement_closed_on_session_exit(
    client: client_module.EventSubClient,
    connection: MagicMock,
    transport: tuple[Mock, Mock],
    registration: Mock,
) -> None:
    opener, receiver = transport

    replacement = MagicMock()

    opener.side_effect = [
        connection,
        replacement,
    ]

    receiver.side_effect = [
        welcome(),
        replacement_welcome(),
        client_module.EventSubTimeout("Synthetic empty buffer."),
    ]

    with client.open_session() as active:
        buffered = client.reconnect(
            active,
            reconnect_message(),
        )

        assert buffered == []
        assert active.connection is replacement

        replacement.close.assert_not_called()

    replacement.close.assert_called_once()
    connection.__exit__.assert_called_once()

    assert registration.call_count == 4
