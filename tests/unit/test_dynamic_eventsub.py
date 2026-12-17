from unittest.mock import MagicMock, Mock

import pytest

from src.ingestion.chat import ChatMessage
from src.ingestion.dynamic_eventsub import (
    DynamicEventSubClient,
)
from src.ingestion.eventsub import (
    EventSubError,
    EventSubFrame,
    EventSubSession,
)
from src.ingestion.eventsub_client import ActiveSession
from src.ingestion.subscriptions import (
    CHAT_SUBSCRIPTION_TYPES,
    Subscription,
    SubscriptionClient,
    SubscriptionError,
)
from src.ingestion.token_manager import (
    TokenManager,
    TokenSession,
)

OWNER_ID = "1000"
SESSION_ID = "session-test"


def make_subscription(
    channel_id: str,
    kind: str,
) -> Subscription:
    return Subscription(
        subscription_id=f"{channel_id}:{kind}",
        subscription_type=kind,
        channel_id=channel_id,
        cost=0,
    )


def make_session(
    channels: list[str],
) -> ActiveSession:
    subscriptions = {}

    for channel in channels:
        for kind in CHAT_SUBSCRIPTION_TYPES:
            subscription = make_subscription(
                channel,
                kind,
            )

            subscriptions[subscription.subscription_id] = subscription

    return ActiveSession(
        connection=MagicMock(),
        session=EventSubSession(
            session_id=SESSION_ID,
            keepalive_timeout=30,
        ),
        subscriptions=subscriptions,
        user_id=OWNER_ID,
    )


def make_notification(
    channel_id: str,
) -> EventSubFrame:
    kind = "channel.chat.message"

    return EventSubFrame(
        message_id="frame-test",
        message_type="notification",
        timestamp="2026-12-17T12:00:00Z",
        payload={
            "subscription": {
                "id": f"{channel_id}:{kind}",
                "type": kind,
                "version": "1",
                "status": "enabled",
                "condition": {
                    "broadcaster_user_id": channel_id,
                    "user_id": OWNER_ID,
                },
                "transport": {
                    "method": "websocket",
                    "session_id": SESSION_ID,
                },
            },
            "event": {
                "broadcaster_user_id": channel_id,
                "message_id": "550e8400-e29b-41d4-a716-446655440000",
                "message": {
                    "text": "Test message",
                },
            },
        },
    )


@pytest.fixture
def manager() -> Mock:
    manager = Mock(spec=TokenManager)

    manager.get_session.return_value = TokenSession(
        access_token="synthetic-token",
        user_id=OWNER_ID,
    )

    return manager


@pytest.fixture
def client(
    manager: Mock,
) -> DynamicEventSubClient:
    return DynamicEventSubClient(
        manager,
        ["1", "2"],
        b"x" * 32,
    )


@pytest.fixture(autouse=True)
def subscription_api(
    client: DynamicEventSubClient,
    monkeypatch: pytest.MonkeyPatch,
) -> Mock:
    api = Mock(spec_set=SubscriptionClient)

    def create(
        subscription_type: str,
        channel_id: str,
        session_id: str,
    ) -> Subscription:
        assert session_id == SESSION_ID

        return make_subscription(
            channel_id,
            subscription_type,
        )

    api.create_subscription.side_effect = create

    monkeypatch.setattr(
        client,
        "_subscription_client",
        api,
    )

    return api


def test_rotate_single_creator(
    client: DynamicEventSubClient,
    subscription_api: Mock,
) -> None:
    active = make_session(["1", "2"])

    changes = client.reconcile_subscriptions(
        active,
        ["2", "3"],
    )

    assert changes.added == ("3",)
    assert changes.removed == ("1",)
    assert changes.retained == ("2",)

    assert len(active.subscriptions) == 8

    assert {item.channel_id for item in active.subscriptions.values()} == {"2", "3"}

    assert subscription_api.create_subscription.call_count == 4
    assert subscription_api.delete_subscription.call_count == 4

    active.connection.close.assert_not_called()


def test_retained_subscriptions_are_untouched(
    client: DynamicEventSubClient,
) -> None:
    active = make_session(["1", "2"])

    retained = {
        identifier: subscription
        for identifier, subscription in active.subscriptions.items()
        if subscription.channel_id == "2"
    }

    client.reconcile_subscriptions(
        active,
        ["2", "3"],
    )

    for identifier, subscription in retained.items():
        assert active.subscriptions[identifier] is subscription


def test_idempotent_reconciliation(
    client: DynamicEventSubClient,
    subscription_api: Mock,
) -> None:
    active = make_session(["1", "2"])

    changes = client.reconcile_subscriptions(
        active,
        ["1", "2"],
    )

    assert changes.added == ()
    assert changes.removed == ()

    subscription_api.create_subscription.assert_not_called()
    subscription_api.delete_subscription.assert_not_called()


def test_complete_rotation_preserves_connection(
    client: DynamicEventSubClient,
    subscription_api: Mock,
) -> None:
    active = make_session(["1", "2"])

    client.reconcile_subscriptions(
        active,
        ["3", "4"],
    )

    operations = [call[0] for call in subscription_api.mock_calls]

    assert operations == (
        ["delete_subscription"] * 4
        + ["create_subscription"] * 4
        + ["delete_subscription"] * 4
        + ["create_subscription"] * 4
    )

    assert len(active.subscriptions) == 8

    active.connection.close.assert_not_called()


def test_retired_notification_is_ignored(
    client: DynamicEventSubClient,
) -> None:
    active = make_session(["1", "2"])

    client.reconcile_subscriptions(
        active,
        ["2", "3"],
    )

    result = client._route_frame(
        active,
        make_notification("1"),
    )

    assert result is None


def test_new_creator_notification(
    client: DynamicEventSubClient,
) -> None:
    active = make_session(["1", "2"])

    client.reconcile_subscriptions(
        active,
        ["2", "3"],
    )

    result = client._route_frame(
        active,
        make_notification("3"),
    )

    assert isinstance(result, ChatMessage)
    assert result.channel_id == "3"


def test_unknown_notification_is_rejected(
    client: DynamicEventSubClient,
) -> None:
    active = make_session(["1", "2"])

    with pytest.raises(
        EventSubError,
        match="Unknown subscription",
    ):
        client._route_frame(
            active,
            make_notification("999"),
        )


def test_partial_rotation_failure_closes_session(
    client: DynamicEventSubClient,
    subscription_api: Mock,
) -> None:
    active = make_session(["1", "2"])

    subscription_api.create_subscription.side_effect = SubscriptionError(
        "Controlled subscription failure."
    )

    with pytest.raises(SubscriptionError):
        client.reconcile_subscriptions(
            active,
            ["2", "3"],
        )

    active.connection.close.assert_called_once()

    assert client.desired_channels == ("2", "3")


@pytest.mark.parametrize(
    "channels",
    [
        [],
        ["1", "1"],
        ["invalid"],
        [str(index) for index in range(1, 12)],
    ],
)
def test_invalid_target_channels(
    client: DynamicEventSubClient,
    subscription_api: Mock,
    channels: list[str],
) -> None:
    active = make_session(["1", "2"])

    with pytest.raises(ValueError):
        client.reconcile_subscriptions(
            active,
            channels,
        )

    subscription_api.create_subscription.assert_not_called()
    subscription_api.delete_subscription.assert_not_called()


def test_incomplete_subscription_group(
    client: DynamicEventSubClient,
) -> None:
    active = make_session(["1", "2"])

    del active.subscriptions["1:channel.chat.message"]

    with pytest.raises(
        EventSubError,
        match="Incomplete channel subscription state",
    ):
        client.reconcile_subscriptions(
            active,
            ["2", "3"],
        )
