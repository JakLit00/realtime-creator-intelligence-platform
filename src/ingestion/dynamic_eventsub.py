from collections.abc import Iterator, Sequence
from contextlib import contextmanager, suppress
from dataclasses import dataclass

from src.ingestion.chat import ChatMessage
from src.ingestion.creator_selection import (
    MAX_MONITORED_CREATORS,
)
from src.ingestion.eventsub import (
    EventSubError,
    EventSubFrame,
)
from src.ingestion.eventsub_client import (
    ActiveSession,
    EventSubClient,
    ModerationNotice,
)
from src.ingestion.subscriptions import (
    CHAT_SUBSCRIPTION_TYPES,
    SubscriptionError,
)
from src.ingestion.token_manager import TokenManager


@dataclass(frozen=True)
class SubscriptionChanges:
    added: tuple[str, ...]
    removed: tuple[str, ...]
    retained: tuple[str, ...]


def validate_channels(
    channel_ids: Sequence[str],
) -> tuple[str, ...]:
    channels = tuple(channel_ids)

    if not 1 <= len(channels) <= MAX_MONITORED_CREATORS:
        raise ValueError("Invalid dynamic creator count.")

    if len(set(channels)) != len(channels):
        raise ValueError("Duplicate dynamic creator identifier.")

    if any(not channel.isascii() or not channel.isdecimal() for channel in channels):
        raise ValueError("Invalid dynamic creator identifier.")

    return channels


class DynamicEventSubClient(EventSubClient):
    def __init__(
        self,
        token_manager: TokenManager,
        channel_ids: Sequence[str],
        hmac_key: bytes,
    ) -> None:
        channels = validate_channels(channel_ids)

        super().__init__(
            token_manager,
            list(channels),
            hmac_key,
        )

        self._retired_subscriptions: set[str] = set()

    @property
    def desired_channels(self) -> tuple[str, ...]:
        return self._channel_ids

    @contextmanager
    def open_session(self) -> Iterator[ActiveSession]:
        self._retired_subscriptions.clear()

        with super().open_session() as active:
            yield active

    def _active_channels(
        self,
        active: ActiveSession,
    ) -> set[str]:
        channels: dict[str, list[str]] = {}

        for subscription in active.subscriptions.values():
            channels.setdefault(
                subscription.channel_id,
                [],
            ).append(subscription.subscription_type)

        expected = sorted(CHAT_SUBSCRIPTION_TYPES)

        for subscription_types in channels.values():
            if sorted(subscription_types) != expected:
                raise EventSubError("Incomplete channel subscription state.")

        return set(channels)

    def _add_channel(
        self,
        active: ActiveSession,
        channel_id: str,
    ) -> None:
        for subscription_type in CHAT_SUBSCRIPTION_TYPES:
            subscription = self._subscription_client.create_subscription(
                subscription_type,
                channel_id,
                active.session.session_id,
            )

            identifier = subscription.subscription_id

            if identifier in active.subscriptions or identifier in self._retired_subscriptions:
                raise EventSubError("Duplicate dynamic subscription identifier.")

            active.subscriptions[identifier] = subscription

    def _remove_channel(
        self,
        active: ActiveSession,
        channel_id: str,
    ) -> None:
        identifiers = [
            identifier
            for identifier, subscription in active.subscriptions.items()
            if subscription.channel_id == channel_id
        ]

        for identifier in identifiers:
            self._subscription_client.delete_subscription(
                identifier,
                expected_user_id=active.user_id,
            )

            self._retired_subscriptions.add(identifier)

            del active.subscriptions[identifier]

    def reconcile_subscriptions(
        self,
        active: ActiveSession,
        desired: Sequence[str],
    ) -> SubscriptionChanges:
        channels = validate_channels(desired)

        current = self._active_channels(active)

        target = set(channels)

        added = tuple(channel for channel in channels if channel not in current)

        removed = tuple(sorted(current - target))

        retained = tuple(channel for channel in channels if channel in current)

        changes = SubscriptionChanges(
            added=added,
            removed=removed,
            retained=retained,
        )

        if not added and not removed:
            return changes

        token_session = self._token_manager.get_session()

        if token_session.user_id != active.user_id:
            raise SubscriptionError("Active session owner identity mismatch.")

        self._channel_ids = channels
        self._allowed_channels = frozenset(channels)

        departing = list(removed)
        arriving = list(added)

        try:
            if current and not retained and arriving:
                anchor = departing.pop()

                for channel in departing:
                    self._remove_channel(
                        active,
                        channel,
                    )

                self._add_channel(
                    active,
                    arriving.pop(0),
                )

                self._remove_channel(
                    active,
                    anchor,
                )

            else:
                for channel in departing:
                    self._remove_channel(
                        active,
                        channel,
                    )

            for channel in arriving:
                self._add_channel(
                    active,
                    channel,
                )

            if self._active_channels(active) != target:
                raise EventSubError("Subscription reconciliation failed.")

        except Exception:
            with suppress(Exception):
                active.connection.close()

            raise

        return changes

    def _route_frame(
        self,
        active: ActiveSession,
        frame: EventSubFrame,
    ) -> ChatMessage | ModerationNotice | EventSubFrame | None:
        if frame.message_type in {
            "notification",
            "revocation",
        }:
            metadata = frame.payload.get("subscription")

            if isinstance(metadata, dict):
                identifier = metadata.get("id")

                if isinstance(identifier, str) and identifier in self._retired_subscriptions:
                    return None

        return super()._route_frame(
            active,
            frame,
        )
