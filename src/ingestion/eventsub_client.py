from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass, field

from websockets.sync.client import ClientConnection

from src.ingestion.chat import (
    MIN_HMAC_KEY_LENGTH,
    ChatMessage,
    extract_chat_message,
    pseudonymize_message_id,
)
from src.ingestion.eventsub import (
    EventSubDisconnected,
    EventSubError,
    EventSubFrame,
    EventSubSession,
    EventSubTimeout,
    open_connection,
    parse_reconnect_url,
    parse_welcome,
    receive_frame,
)
from src.ingestion.subscriptions import (
    CHAT_SUBSCRIPTION_TYPES,
    Subscription,
    SubscriptionClient,
)
from src.ingestion.token_manager import TokenManager

MAX_CHANNELS = 15
WELCOME_TIMEOUT = 10
KEEPALIVE_GRACE = 2
MAX_RECONNECT_BUFFER = 256


class SubscriptionRevoked(EventSubError):
    pass


@dataclass(frozen=True)
class ModerationNotice:
    channel_id: str
    event_time: str
    event_type: str
    target_event_id: str | None = None


@dataclass
class ActiveSession:
    connection: ClientConnection = field(repr=False)
    session: EventSubSession
    subscriptions: dict[str, Subscription] = field(repr=False)
    user_id: str = field(repr=False)


class EventSubClient:
    def __init__(
        self,
        token_manager: TokenManager,
        channel_ids: list[str],
        hmac_key: bytes,
    ) -> None:
        if not channel_ids or len(channel_ids) > MAX_CHANNELS:
            raise ValueError("Invalid number of channels.")

        if any(
            not channel_id.isascii() or not channel_id.isdecimal() for channel_id in channel_ids
        ):
            raise ValueError("Invalid channel identifier.")

        if len(set(channel_ids)) != len(channel_ids):
            raise ValueError("Duplicate channel identifiers.")

        if len(hmac_key) < MIN_HMAC_KEY_LENGTH:
            raise ValueError("Invalid HMAC key length.")

        self._token_manager = token_manager
        self._subscription_client = SubscriptionClient(token_manager)
        self._channel_ids = tuple(channel_ids)
        self._allowed_channels = frozenset(channel_ids)
        self._hmac_key = hmac_key

    @contextmanager
    def open_session(self) -> Iterator[ActiveSession]:
        token_session = self._token_manager.get_session()

        with open_connection() as connection:
            welcome = receive_frame(
                connection,
                timeout=WELCOME_TIMEOUT,
            )

            session = parse_welcome(welcome)

            subscriptions: dict[str, Subscription] = {}

            for channel_id in self._channel_ids:
                for subscription_type in CHAT_SUBSCRIPTION_TYPES:
                    subscription = self._subscription_client.create_subscription(
                        subscription_type,
                        channel_id,
                        session.session_id,
                    )

                    if subscription.subscription_id in subscriptions:
                        raise EventSubError("Duplicate subscription identifier.")

                    subscriptions[subscription.subscription_id] = subscription

            active = ActiveSession(
                connection=connection,
                session=session,
                subscriptions=subscriptions,
                user_id=token_session.user_id,
            )

            try:
                yield active
            finally:
                if active.connection is not connection:
                    active.connection.close()

    def _resolve_subscription(
        self,
        active: ActiveSession,
        frame: EventSubFrame,
    ) -> Subscription:
        metadata = frame.payload.get("subscription")

        if not isinstance(metadata, dict):
            raise EventSubError("Missing subscription metadata.")

        subscription_id = metadata.get("id")

        if not isinstance(subscription_id, str):
            raise EventSubError("Invalid subscription identifier.")

        subscription = active.subscriptions.get(subscription_id)

        if subscription is None:
            raise EventSubError("Unknown subscription.")

        condition = metadata.get("condition")
        transport = metadata.get("transport")

        if (
            metadata.get("type") != subscription.subscription_type
            or metadata.get("version") != "1"
            or not isinstance(condition, dict)
            or condition.get("broadcaster_user_id") != subscription.channel_id
            or condition.get("user_id") != active.user_id
            or not isinstance(transport, dict)
            or transport.get("method") != "websocket"
            or transport.get("session_id") != active.session.session_id
        ):
            raise EventSubError("Subscription metadata mismatch.")

        if frame.message_type == "notification" and metadata.get("status") != "enabled":
            raise EventSubError("Inactive subscription.")

        return subscription

    def _extract_moderation(
        self,
        frame: EventSubFrame,
        subscription: Subscription,
    ) -> ModerationNotice:
        event = frame.payload.get("event")

        if not isinstance(event, dict):
            raise EventSubError("Invalid moderation event.")

        channel_id = subscription.channel_id

        if event.get("broadcaster_user_id") != channel_id:
            raise EventSubError("Moderation channel mismatch.")

        target_event_id = None

        if subscription.subscription_type == "channel.chat.message_delete":
            message_id = event.get("message_id")

            if not isinstance(message_id, str):
                raise EventSubError("Missing deleted message ID.")

            target_event_id = pseudonymize_message_id(
                channel_id,
                message_id,
                self._hmac_key,
            )

        return ModerationNotice(
            channel_id=channel_id,
            event_time=frame.timestamp,
            event_type=subscription.subscription_type,
            target_event_id=target_event_id,
        )

    def receive(
        self,
        active: ActiveSession,
    ) -> ChatMessage | ModerationNotice | EventSubFrame | None:
        frame = receive_frame(
            active.connection,
            timeout=(active.session.keepalive_timeout + KEEPALIVE_GRACE),
        )

        return self._route_frame(active, frame)

    def _route_frame(
        self,
        active: ActiveSession,
        frame: EventSubFrame,
    ) -> ChatMessage | ModerationNotice | EventSubFrame | None:

        if frame.message_type == "session_keepalive":
            return None

        if frame.message_type == "session_reconnect":
            return frame

        if frame.message_type == "revocation":
            self._resolve_subscription(active, frame)

            raise SubscriptionRevoked("EventSub subscription revoked.")

        if frame.message_type != "notification":
            raise EventSubError("Unexpected EventSub frame.")

        subscription = self._resolve_subscription(
            active,
            frame,
        )

        if subscription.subscription_type == "channel.chat.message":
            return extract_chat_message(
                frame,
                self._allowed_channels,
                self._hmac_key,
            )

        return self._extract_moderation(
            frame,
            subscription,
        )

    def reconnect(
        self,
        active: ActiveSession,
        frame: EventSubFrame,
    ) -> list[ChatMessage | ModerationNotice]:
        reconnect_url = parse_reconnect_url(
            frame,
            active.session.session_id,
        )

        previous = active.connection
        replacement = open_connection(reconnect_url)

        buffered: list[ChatMessage | ModerationNotice] = []

        try:
            welcome = receive_frame(
                replacement,
                timeout=WELCOME_TIMEOUT,
            )

            session = parse_welcome(welcome)

            for _ in range(MAX_RECONNECT_BUFFER):
                try:
                    pending = receive_frame(
                        previous,
                        timeout=0,
                    )
                except (
                    EventSubTimeout,
                    EventSubDisconnected,
                ):
                    break

                result = self._route_frame(
                    active,
                    pending,
                )

                if isinstance(result, EventSubFrame):
                    raise EventSubError("Unexpected reconnect during handover.")

                if result is not None:
                    buffered.append(result)

            else:
                raise EventSubError("Reconnect buffer limit exceeded.")

            previous.close()

        except BaseException:
            replacement.close()
            raise

        active.connection = replacement
        active.session = session

        return buffered
