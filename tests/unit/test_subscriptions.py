import json
from io import BytesIO
from unittest.mock import Mock
from urllib.error import HTTPError, URLError

import pytest

from src.ingestion import subscriptions
from src.ingestion.token_manager import TokenManager, TokenSession

CHANNEL_ID = "1001"
USER_ID = "2001"
SESSION_ID = "test-session"
SUBSCRIPTION_TYPE = "channel.chat.message"


def subscription_record(
    subscription_type: str = SUBSCRIPTION_TYPE,
    **overrides: object,
) -> dict:
    record = {
        "id": "test-subscription",
        "status": "enabled",
        "type": subscription_type,
        "version": "1",
        "condition": {
            "broadcaster_user_id": CHANNEL_ID,
            "user_id": USER_ID,
        },
        "transport": {
            "method": "websocket",
            "session_id": SESSION_ID,
        },
        "cost": 0,
    }

    record.update(overrides)

    return record


def api_response(
    data: object,
    status: int = 202,
) -> BytesIO:
    response = BytesIO(json.dumps(data).encode("utf-8"))
    response.status = status

    return response


def success_response(
    subscription_type: str = SUBSCRIPTION_TYPE,
) -> BytesIO:
    return api_response({"data": [subscription_record(subscription_type)]})


def http_error(
    status: int,
    headers: dict[str, str] | None = None,
) -> HTTPError:
    return HTTPError(
        url=subscriptions.SUBSCRIPTIONS_URL,
        code=status,
        msg="Synthetic HTTP error",
        hdrs=headers or {},
        fp=None,
    )


@pytest.fixture
def manager() -> Mock:
    mock = Mock(spec=TokenManager)
    mock.client_id = "test-client"

    mock.get_session.return_value = TokenSession(
        access_token="test-token",
        user_id=USER_ID,
    )

    mock.refresh_after_unauthorized.return_value = TokenSession(
        access_token="refreshed-token",
        user_id=USER_ID,
    )

    return mock


@pytest.fixture(autouse=True)
def http_mock(monkeypatch: pytest.MonkeyPatch) -> Mock:
    mock = Mock(side_effect=AssertionError("Network access forbidden"))

    monkeypatch.setattr(subscriptions, "urlopen", mock)

    return mock


@pytest.fixture
def client(manager: Mock) -> subscriptions.SubscriptionClient:
    return subscriptions.SubscriptionClient(manager)


@pytest.mark.parametrize(
    "subscription_type",
    subscriptions.CHAT_SUBSCRIPTION_TYPES,
)
def test_create_subscription(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
    subscription_type: str,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = success_response(subscription_type)

    result = client.create_subscription(
        subscription_type,
        CHANNEL_ID,
        SESSION_ID,
    )

    assert result.subscription_id == "test-subscription"
    assert result.subscription_type == subscription_type
    assert result.channel_id == CHANNEL_ID
    assert result.cost == 0

    request = http_mock.call_args.args[0]
    body = json.loads(request.data)

    headers = {key.lower(): value for key, value in request.header_items()}

    assert request.full_url == subscriptions.SUBSCRIPTIONS_URL
    assert request.get_method() == "POST"
    assert headers["authorization"] == "Bearer test-token"
    assert headers["client-id"] == "test-client"
    assert headers["content-type"] == "application/json"

    assert body == {
        "type": subscription_type,
        "version": "1",
        "condition": {
            "broadcaster_user_id": CHANNEL_ID,
            "user_id": USER_ID,
        },
        "transport": {
            "method": "websocket",
            "session_id": SESSION_ID,
        },
    }

    assert http_mock.call_args.kwargs["timeout"] == 8
    assert "test-subscription" not in repr(result)


@pytest.mark.parametrize(
    ("subscription_type", "channel_id", "session_id"),
    [
        ("unknown", CHANNEL_ID, SESSION_ID),
        (SUBSCRIPTION_TYPE, "", SESSION_ID),
        (SUBSCRIPTION_TYPE, "invalid", SESSION_ID),
        (SUBSCRIPTION_TYPE, CHANNEL_ID, ""),
        (SUBSCRIPTION_TYPE, CHANNEL_ID, " "),
    ],
)
def test_invalid_arguments(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
    subscription_type: str,
    channel_id: str,
    session_id: str,
) -> None:
    with pytest.raises(ValueError):
        client.create_subscription(
            subscription_type,
            channel_id,
            session_id,
        )

    http_mock.assert_not_called()


@pytest.mark.parametrize(
    "overrides",
    [
        {"id": ""},
        {"status": "revoked"},
        {"type": "unknown"},
        {"version": "2"},
        {"condition": {}},
        {"transport": None},
        {"transport": {"method": "webhook"}},
        {
            "transport": {
                "method": "websocket",
                "session_id": "wrong-session",
            }
        },
        {"cost": True},
        {"cost": -1},
    ],
)
def test_invalid_subscription_record(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
    overrides: dict,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = api_response({"data": [subscription_record(**overrides)]})

    with pytest.raises(subscriptions.SubscriptionError):
        client.create_subscription(
            SUBSCRIPTION_TYPE,
            CHANNEL_ID,
            SESSION_ID,
        )


@pytest.mark.parametrize(
    "response",
    [
        [],
        {"data": []},
        {"data": {}},
        {"data": [None]},
    ],
)
def test_invalid_response_structure(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
    response: object,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = api_response(response)

    with pytest.raises(subscriptions.SubscriptionError):
        client.create_subscription(
            SUBSCRIPTION_TYPE,
            CHANNEL_ID,
            SESSION_ID,
        )


@pytest.mark.parametrize(
    ("status", "headers", "expected_reset"),
    [
        (400, {}, None),
        (403, {}, None),
        (409, {}, None),
        (429, {"Ratelimit-Reset": "1797350460"}, 1797350460),
        (503, {}, None),
    ],
)
def test_http_errors(
    client: subscriptions.SubscriptionClient,
    manager: Mock,
    http_mock: Mock,
    status: int,
    headers: dict[str, str],
    expected_reset: int | None,
) -> None:
    http_mock.side_effect = http_error(status, headers)

    with pytest.raises(subscriptions.SubscriptionHTTPError) as error:
        client.create_subscription(
            SUBSCRIPTION_TYPE,
            CHANNEL_ID,
            SESSION_ID,
        )

    assert error.value.status_code == status
    assert error.value.rate_limit_reset == expected_reset

    manager.refresh_after_unauthorized.assert_not_called()
    http_mock.assert_called_once()


def test_refresh_on_unauthorized(
    client: subscriptions.SubscriptionClient,
    manager: Mock,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = [
        http_error(401),
        success_response(),
    ]

    result = client.create_subscription(
        SUBSCRIPTION_TYPE,
        CHANNEL_ID,
        SESSION_ID,
    )

    assert result.subscription_type == SUBSCRIPTION_TYPE
    assert http_mock.call_count == 2

    manager.refresh_after_unauthorized.assert_called_once_with("test-token")

    request = http_mock.call_args_list[1].args[0]

    assert request.get_header("Authorization") == ("Bearer refreshed-token")


def test_unauthorized_retry_is_bounded(
    client: subscriptions.SubscriptionClient,
    manager: Mock,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = [
        http_error(401),
        http_error(401),
    ]

    with pytest.raises(subscriptions.SubscriptionHTTPError) as error:
        client.create_subscription(
            SUBSCRIPTION_TYPE,
            CHANNEL_ID,
            SESSION_ID,
        )

    assert error.value.status_code == 401
    assert http_mock.call_count == 2
    manager.refresh_after_unauthorized.assert_called_once()


def test_token_identity_change(
    client: subscriptions.SubscriptionClient,
    manager: Mock,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = http_error(401)

    manager.refresh_after_unauthorized.return_value = TokenSession(
        access_token="refreshed-token",
        user_id="different-user",
    )

    with pytest.raises(
        subscriptions.SubscriptionError,
        match="Token user identity changed",
    ):
        client.create_subscription(
            SUBSCRIPTION_TYPE,
            CHANNEL_ID,
            SESSION_ID,
        )

    http_mock.assert_called_once()


def test_network_error(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = URLError("Synthetic network error")

    with pytest.raises(subscriptions.SubscriptionError):
        client.create_subscription(
            SUBSCRIPTION_TYPE,
            CHANNEL_ID,
            SESSION_ID,
        )


def test_invalid_json(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    response = BytesIO(b"invalid-json")
    response.status = 202

    http_mock.side_effect = None
    http_mock.return_value = response

    with pytest.raises(subscriptions.SubscriptionError):
        client.create_subscription(
            SUBSCRIPTION_TYPE,
            CHANNEL_ID,
            SESSION_ID,
        )


def test_unexpected_http_status(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = api_response(
        {"data": [subscription_record()]},
        status=200,
    )

    with pytest.raises(subscriptions.SubscriptionError):
        client.create_subscription(
            SUBSCRIPTION_TYPE,
            CHANNEL_ID,
            SESSION_ID,
        )
