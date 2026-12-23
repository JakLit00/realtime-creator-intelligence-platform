from datetime import UTC, datetime
from threading import Event
from unittest.mock import MagicMock, Mock

import pytest

from src.common.creator_registry import CreatorRegistry
from src.ingestion.chat import ChatMessage
from src.ingestion.creator_controller import (
    CreatorController,
    CreatorSnapshot,
)
from src.ingestion.creator_rotation import (
    RotationPlan,
    TrackedCreator,
)
from src.ingestion.creator_selection import LiveCandidate
from src.ingestion.dynamic_eventsub import (
    DynamicEventSubClient,
)
from src.ingestion.dynamic_recovery import (
    run_dynamic_eventsub,
)
from src.ingestion.eventsub import EventSubDisconnected
from src.ingestion.source_health import GatewayStop
from src.ingestion.token_manager import TokenManager

NOW = datetime(
    2026,
    12,
    17,
    12,
    0,
    tzinfo=UTC,
)


def make_snapshot(
    revision: int,
    channels: list[int],
) -> CreatorSnapshot:
    tracked = tuple(
        TrackedCreator(
            candidate=LiveCandidate(
                channel_id=str(channel),
                user_login=f"creator_{channel}",
                stream_id=f"stream_{channel}",
                category_id="100",
                category_name="Just Chatting",
                viewer_count=1000,
                language="en",
            )
        )
        for channel in channels
    )

    return CreatorSnapshot(
        revision=revision,
        observed_at=NOW,
        plan=RotationPlan(
            tracked=tracked,
            added=(),
            offline_started=(),
            resumed=(),
            expired=(),
            language_changed=(),
        ),
    )


@pytest.fixture
def controller() -> Mock:
    return Mock(spec=CreatorController)


@pytest.fixture
def registry() -> Mock:
    return Mock(spec=CreatorRegistry)


@pytest.fixture
def client(
    monkeypatch: pytest.MonkeyPatch,
) -> Mock:
    client = Mock(spec=DynamicEventSubClient)

    client.open_session.return_value = MagicMock()

    monkeypatch.setattr(
        "src.ingestion.dynamic_recovery.DynamicEventSubClient",
        Mock(return_value=client),
    )

    return client


@pytest.mark.parametrize(
    ("planned", "expected_reason"),
    [(True, "PLANNED_SHUTDOWN"), (False, "UNPLANNED_SHUTDOWN")],
)
def test_dynamic_rotation(
    controller: Mock,
    registry: Mock,
    client: Mock,
    planned: bool,
    expected_reason: str,
) -> None:
    stop = GatewayStop()

    controller.snapshot.side_effect = [
        make_snapshot(1, [1, 2]),
        make_snapshot(2, [2, 3]),
    ]

    message = ChatMessage(
        event_id="a" * 64,
        channel_id="3",
        event_time="2026-12-17T12:00:00Z",
        text="Test message",
    )

    def receive(active):
        if planned:
            stop.request_planned_shutdown()
        else:
            stop.set()
        return message

    client.receive.side_effect = receive

    items = list(
        run_dynamic_eventsub(
            Mock(spec=TokenManager),
            b"x" * 32,
            controller,
            registry,
            stop,
        )
    )

    assert items[0] == message
    shutdown = items[1]
    assert isinstance(shutdown, dict)
    assert shutdown["payload"]["reason"] == expected_reason

    client.open_session.assert_called_once()

    client.reconcile_subscriptions.assert_called_once()

    assert client.reconcile_subscriptions.call_args.args[1] == ("2", "3")

    assert registry.register.call_count == 2

    assert registry.register.call_args.args[0] == (
        ("2", "creator_2"),
        ("3", "creator_3"),
    )


def test_idle_without_creators(
    controller: Mock,
    registry: Mock,
    client: Mock,
) -> None:
    controller.snapshot.return_value = make_snapshot(
        1,
        [],
    )

    stop = Mock(spec=Event)

    stop.is_set.return_value = False
    stop.wait.return_value = True

    items = list(
        run_dynamic_eventsub(
            Mock(spec=TokenManager),
            b"x" * 32,
            controller,
            registry,
            stop,
        )
    )

    assert items == []

    client.open_session.assert_not_called()
    registry.register.assert_not_called()


def test_session_closed_when_no_creators_remain(
    controller: Mock,
    registry: Mock,
    client: Mock,
) -> None:
    controller.snapshot.side_effect = [
        make_snapshot(1, [1]),
        make_snapshot(2, []),
        make_snapshot(2, []),
    ]

    stop = Mock(spec=Event)

    stop.is_set.return_value = False
    stop.wait.return_value = True

    items = list(
        run_dynamic_eventsub(
            Mock(spec=TokenManager),
            b"x" * 32,
            controller,
            registry,
            stop,
        )
    )

    assert items == []

    client.open_session.assert_called_once()

    client.open_session.return_value.__exit__.assert_called_once()

    client.receive.assert_not_called()

    registry.register.assert_called_once()


def test_failed_session_does_not_register_creators(
    controller: Mock,
    registry: Mock,
    client: Mock,
) -> None:
    controller.snapshot.return_value = make_snapshot(
        1,
        [1],
    )

    client.open_session.side_effect = EventSubDisconnected("Controlled connection failure.")

    stop = Event()

    recovery = run_dynamic_eventsub(
        Mock(spec=TokenManager),
        b"x" * 32,
        controller,
        registry,
        stop,
        max_failures=1,
    )

    event = next(recovery)

    assert isinstance(event, dict)
    assert event["event_type"] == "source.health"
    assert event["payload"]["reason"] == "CONNECTION_LOST"

    with pytest.raises(EventSubDisconnected):
        next(recovery)

    registry.register.assert_not_called()


def test_published_channels_follow_rotation(
    controller: Mock,
    registry: Mock,
    client: Mock,
) -> None:
    stop = Event()

    controller.snapshot.side_effect = [
        make_snapshot(1, [1, 2]),
        make_snapshot(2, [2, 3]),
    ]

    callback = Mock()

    def receive(active):
        stop.set()
        return None

    client.receive.side_effect = receive

    list(
        run_dynamic_eventsub(
            Mock(spec=TokenManager),
            b"x" * 32,
            controller,
            registry,
            stop,
            channels_changed=callback,
        )
    )

    assert [call.args[0] for call in callback.call_args_list] == [
        ("1", "2"),
        ("2", "3"),
    ]


def test_published_channels_cleared_on_idle(
    controller: Mock,
    registry: Mock,
    client: Mock,
) -> None:
    controller.snapshot.side_effect = [
        make_snapshot(1, [1]),
        make_snapshot(2, []),
        make_snapshot(2, []),
    ]

    stop = Mock(spec=Event)

    stop.is_set.return_value = False
    stop.wait.return_value = True

    callback = Mock()

    list(
        run_dynamic_eventsub(
            Mock(spec=TokenManager),
            b"x" * 32,
            controller,
            registry,
            stop,
            channels_changed=callback,
        )
    )

    assert [call.args[0] for call in callback.call_args_list] == [
        ("1",),
        (),
    ]
