from threading import Event
from unittest.mock import MagicMock, Mock

import pytest

from src.ingestion import recovery
from src.ingestion.chat import ChatMessage
from src.ingestion.eventsub import (
    EventSubDisconnected,
    EventSubFrame,
    EventSubTimeout,
)
from src.ingestion.eventsub_client import (
    EventSubClient,
    SubscriptionRevoked,
)
from src.ingestion.oauth import OAuthError
from src.ingestion.source_health import GatewayStop
from src.ingestion.subscriptions import SubscriptionHTTPError

TIMESTAMP = "2026-12-15T17:00:00Z"


@pytest.fixture
def client() -> Mock:
    client = Mock(spec=EventSubClient)
    client.open_session.return_value = MagicMock()

    return client


@pytest.fixture
def stop(monkeypatch: pytest.MonkeyPatch) -> GatewayStop:
    event = GatewayStop()

    monkeypatch.setattr(
        event,
        "wait",
        Mock(side_effect=lambda delay: event.is_set()),
    )

    return event


@pytest.fixture
def chat_message() -> ChatMessage:
    return ChatMessage(
        event_id="test-event-id",
        channel_id="1001",
        event_time=TIMESTAMP,
        text="Synthetic test message",
    )


def test_recovery_after_connection_failure(
    client: Mock,
    stop: GatewayStop,
    chat_message: ChatMessage,
) -> None:
    client.open_session.side_effect = [
        EventSubDisconnected("Synthetic failure."),
        MagicMock(),
    ]

    client.receive.return_value = chat_message

    events = recovery.run_eventsub(client, stop)

    opened = next(events)

    assert opened["payload"]["status"] == "GAP_OPEN"
    assert opened["payload"]["reason"] == "CONNECTION_LOST"

    closed = next(events)

    assert closed["payload"]["status"] == "GAP_CLOSED"
    assert closed["payload"]["gap_id"] == opened["payload"]["gap_id"]

    assert next(events) is chat_message

    stop.request_planned_shutdown()

    shutdown = next(events)

    assert shutdown["payload"]["reason"] == "PLANNED_SHUTDOWN"

    with pytest.raises(StopIteration):
        next(events)

    assert client.open_session.call_count == 2


def test_controlled_reconnect(
    client: Mock,
    stop: Event,
    chat_message: ChatMessage,
) -> None:
    frame = EventSubFrame(
        message_id="test-reconnect",
        message_type="session_reconnect",
        timestamp=TIMESTAMP,
        payload={},
    )

    client.receive.return_value = frame
    client.reconnect.return_value = [chat_message]

    events = recovery.run_eventsub(client, stop)

    assert next(events) is chat_message

    client.reconnect.assert_called_once()
    client.open_session.assert_called_once()

    stop.set()

    shutdown = next(events)

    assert shutdown["payload"]["reason"] == "UNPLANNED_SHUTDOWN"

    with pytest.raises(StopIteration):
        next(events)


@pytest.mark.parametrize(
    ("error", "reason"),
    [
        (
            SubscriptionRevoked("Synthetic revocation."),
            "SUBSCRIPTION_REVOKED",
        ),
        (
            SubscriptionHTTPError(403),
            "AUTHENTICATION_FAILED",
        ),
        (
            OAuthError("Synthetic OAuth failure."),
            "AUTHENTICATION_FAILED",
        ),
    ],
)
def test_permanent_failure(
    client: Mock,
    stop: Event,
    error: Exception,
    reason: str,
) -> None:
    client.open_session.side_effect = error

    events = recovery.run_eventsub(client, stop)

    opened = next(events)

    assert opened["payload"]["reason"] == reason

    with pytest.raises(type(error)):
        next(events)

    client.open_session.assert_called_once()
    stop.wait.assert_not_called()


def test_retry_limit(
    client: Mock,
    stop: Event,
) -> None:
    client.open_session.side_effect = EventSubDisconnected("Synthetic failure.")

    events = recovery.run_eventsub(
        client,
        stop,
        max_failures=2,
    )

    opened = next(events)

    assert opened["payload"]["status"] == "GAP_OPEN"

    with pytest.raises(EventSubDisconnected):
        next(events)

    assert client.open_session.call_count == 2
    stop.wait.assert_called_once()


def test_keepalive_timeout(
    client: Mock,
    stop: Event,
) -> None:
    client.receive.side_effect = [
        None,
        EventSubTimeout("Synthetic timeout."),
    ]

    events = recovery.run_eventsub(client, stop)

    opened = next(events)

    assert opened["payload"]["reason"] == "KEEPALIVE_TIMEOUT"

    stop.set()

    with pytest.raises(StopIteration):
        next(events)


def test_rate_limit(
    client: Mock,
    stop: Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client.open_session.side_effect = SubscriptionHTTPError(
        429,
        rate_limit_reset=1797350460,
    )

    delay = Mock(return_value=120.0)

    monkeypatch.setattr(
        recovery,
        "retry_delay",
        delay,
    )

    stop.wait.side_effect = None
    stop.wait.return_value = True

    events = recovery.run_eventsub(client, stop)

    opened = next(events)

    assert opened["payload"]["reason"] == "RATE_LIMITED"

    with pytest.raises(StopIteration):
        next(events)

    delay.assert_called_once_with(
        0,
        rate_limited=True,
        rate_limit_reset=1797350460,
    )

    stop.wait.assert_called_once_with(120.0)


def test_service_unavailable_retry_once(
    client: Mock,
    stop: Event,
) -> None:
    client.open_session.side_effect = SubscriptionHTTPError(503)

    events = recovery.run_eventsub(client, stop)

    opened = next(events)

    assert opened["payload"]["reason"] == "API_UNAVAILABLE"

    with pytest.raises(SubscriptionHTTPError):
        next(events)

    assert client.open_session.call_count == 2
    stop.wait.assert_called_once()


def test_stop_before_start(
    client: Mock,
    stop: Event,
) -> None:
    stop.set()

    assert list(recovery.run_eventsub(client, stop)) == []

    client.open_session.assert_not_called()
