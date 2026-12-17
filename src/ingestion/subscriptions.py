import json
from dataclasses import dataclass, field
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from src.ingestion.token_manager import TokenManager, TokenSession

SUBSCRIPTIONS_URL = "https://api.twitch.tv/helix/eventsub/subscriptions"

HTTP_TIMEOUT = 8

CHAT_SUBSCRIPTION_TYPES = (
    "channel.chat.message",
    "channel.chat.message_delete",
    "channel.chat.clear",
    "channel.chat.clear_user_messages",
)


class SubscriptionError(RuntimeError):
    pass


class SubscriptionHTTPError(SubscriptionError):
    def __init__(
        self,
        status_code: int,
        rate_limit_reset: int | None = None,
    ) -> None:
        self.status_code = status_code
        self.rate_limit_reset = rate_limit_reset

        super().__init__(f"EventSub subscription failed: HTTP {status_code}.")


@dataclass(frozen=True)
class Subscription:
    subscription_id: str = field(repr=False)
    subscription_type: str
    channel_id: str
    cost: int


class SubscriptionClient:
    def __init__(self, token_manager: TokenManager) -> None:
        self._token_manager = token_manager

    def _request(
        self,
        body: dict[str, Any],
        session: TokenSession,
    ) -> dict[str, Any]:
        request = Request(
            SUBSCRIPTIONS_URL,
            data=json.dumps(body).encode("utf-8"),
            headers={
                "Authorization": f"Bearer {session.access_token}",
                "Client-Id": self._token_manager.client_id,
                "Content-Type": "application/json",
                "Accept": "application/json",
            },
            method="POST",
        )

        try:
            with urlopen(request, timeout=HTTP_TIMEOUT) as response:
                if response.status != 202:
                    raise SubscriptionError("Unexpected subscription response status.")

                result = json.load(response)

        except HTTPError as error:
            reset = error.headers.get("Ratelimit-Reset", "") if error.headers is not None else ""

            raise SubscriptionHTTPError(
                status_code=error.code,
                rate_limit_reset=int(reset) if reset.isdigit() else None,
            ) from None

        except (URLError, TimeoutError, ValueError):
            raise SubscriptionError("EventSub subscription request failed.") from None

        if not isinstance(result, dict):
            raise SubscriptionError("Invalid subscription response.")

        return result

    @staticmethod
    def _parse_response(
        response: dict[str, Any],
        body: dict[str, Any],
    ) -> Subscription:
        data = response.get("data")

        if not isinstance(data, list) or len(data) != 1:
            raise SubscriptionError("Invalid subscription response structure.")

        item = data[0]

        if not isinstance(item, dict):
            raise SubscriptionError("Invalid subscription record.")

        subscription_id = item.get("id")
        cost = item.get("cost")
        transport = item.get("transport")

        if (
            not isinstance(subscription_id, str)
            or not subscription_id
            or item.get("status") != "enabled"
            or item.get("type") != body["type"]
            or item.get("version") != body["version"]
            or item.get("condition") != body["condition"]
            or not isinstance(transport, dict)
            or transport.get("method") != "websocket"
            or transport.get("session_id") != body["transport"]["session_id"]
            or type(cost) is not int
            or cost < 0
        ):
            raise SubscriptionError("Unexpected subscription record.")

        return Subscription(
            subscription_id=subscription_id,
            subscription_type=body["type"],
            channel_id=body["condition"]["broadcaster_user_id"],
            cost=cost,
        )

    def create_subscription(
        self,
        subscription_type: str,
        channel_id: str,
        session_id: str,
    ) -> Subscription:
        if subscription_type not in CHAT_SUBSCRIPTION_TYPES:
            raise ValueError("Unsupported subscription type.")

        if not channel_id.isascii() or not channel_id.isdecimal():
            raise ValueError("Invalid channel identifier.")

        if not session_id or not session_id.strip():
            raise ValueError("Invalid WebSocket session identifier.")

        session = self._token_manager.get_session()

        body = {
            "type": subscription_type,
            "version": "1",
            "condition": {
                "broadcaster_user_id": channel_id,
                "user_id": session.user_id,
            },
            "transport": {
                "method": "websocket",
                "session_id": session_id,
            },
        }

        try:
            response = self._request(body, session)

        except SubscriptionHTTPError as error:
            if error.status_code != 401:
                raise

            refreshed = self._token_manager.refresh_after_unauthorized(session.access_token)

            if refreshed.user_id != session.user_id:
                raise SubscriptionError("Token user identity changed.") from None

            response = self._request(body, refreshed)

        return self._parse_response(response, body)

    def _delete_request(
        self,
        subscription_id: str,
        session: TokenSession,
    ) -> None:
        parameters = urlencode({"id": subscription_id})

        request = Request(
            f"{SUBSCRIPTIONS_URL}?{parameters}",
            headers={
                "Authorization": f"Bearer {session.access_token}",
                "Client-Id": self._token_manager.client_id,
                "Accept": "application/json",
            },
            method="DELETE",
        )

        try:
            with urlopen(
                request,
                timeout=HTTP_TIMEOUT,
            ) as response:
                if response.status != 204:
                    raise SubscriptionError("Unexpected deletion response status.")

        except HTTPError as error:
            if error.code == 404:
                return

            reset = error.headers.get("Ratelimit-Reset", "") if error.headers is not None else ""

            raise SubscriptionHTTPError(
                status_code=error.code,
                rate_limit_reset=(int(reset) if reset.isdigit() else None),
            ) from None

        except (URLError, TimeoutError, ValueError):
            raise SubscriptionError("EventSub deletion request failed.") from None

    def delete_subscription(
        self,
        subscription_id: str,
        *,
        expected_user_id: str,
    ) -> None:
        if (
            not isinstance(subscription_id, str)
            or not subscription_id.strip()
            or subscription_id != subscription_id.strip()
        ):
            raise ValueError("Invalid subscription identifier.")

        if not isinstance(expected_user_id, str) or not expected_user_id.strip():
            raise ValueError("Invalid subscription owner.")

        session = self._token_manager.get_session()

        if session.user_id != expected_user_id:
            raise SubscriptionError("Subscription owner identity mismatch.")

        try:
            self._delete_request(
                subscription_id,
                session,
            )

        except SubscriptionHTTPError as error:
            if error.status_code != 401:
                raise

            refreshed = self._token_manager.refresh_after_unauthorized(session.access_token)

            if refreshed.user_id != expected_user_id:
                raise SubscriptionError("Token user identity changed.") from None

            self._delete_request(
                subscription_id,
                refreshed,
            )
