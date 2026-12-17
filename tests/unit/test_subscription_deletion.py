from io import BytesIO
from unittest.mock import Mock
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import pytest

from src.ingestion import subscriptions
from src.ingestion.token_manager import TokenManager, TokenSession

OWNER_ID = "1001"
SUBSCRIPTION_ID = "test-subscription"


def response(status: int = 204) -> BytesIO:
    result = BytesIO()
    result.status = status

    return result


def http_error(
    status: int,
    headers: dict | None = None,
) -> HTTPError:
    return HTTPError(
        subscriptions.SUBSCRIPTIONS_URL,
        status,
        "Controlled HTTP error",
        headers or {},
        None,
    )


@pytest.fixture
def manager() -> Mock:
    manager = Mock(spec=TokenManager)

    manager.client_id = "test-client"

    manager.get_session.return_value = TokenSession(
        access_token="test-token",
        user_id=OWNER_ID,
    )

    manager.refresh_after_unauthorized.return_value = TokenSession(
        access_token="refreshed-token",
        user_id=OWNER_ID,
    )

    return manager


@pytest.fixture
def http_mock(
    monkeypatch: pytest.MonkeyPatch,
) -> Mock:
    mock = Mock(
        side_effect=AssertionError("Unexpected network request."),
    )

    monkeypatch.setattr(
        subscriptions,
        "urlopen",
        mock,
    )

    return mock


@pytest.fixture
def client(
    manager: Mock,
) -> subscriptions.SubscriptionClient:
    return subscriptions.SubscriptionClient(
        manager,
    )


def test_delete_subscription(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = response()

    client.delete_subscription(
        SUBSCRIPTION_ID,
        expected_user_id=OWNER_ID,
    )

    request = http_mock.call_args.args[0]

    assert request.get_method() == "DELETE"

    assert parse_qs(
        urlsplit(request.full_url).query,
    ) == {
        "id": [SUBSCRIPTION_ID],
    }

    assert request.get_header("Authorization") == "Bearer test-token"

    assert request.get_header("Client-id") == "test-client"

    assert http_mock.call_args.kwargs["timeout"] == subscriptions.HTTP_TIMEOUT


def test_already_deleted_subscription(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = http_error(404)

    client.delete_subscription(
        SUBSCRIPTION_ID,
        expected_user_id=OWNER_ID,
    )

    http_mock.assert_called_once()


def test_refresh_on_unauthorized(
    client: subscriptions.SubscriptionClient,
    manager: Mock,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = [
        http_error(401),
        response(),
    ]

    client.delete_subscription(
        SUBSCRIPTION_ID,
        expected_user_id=OWNER_ID,
    )

    manager.refresh_after_unauthorized.assert_called_once_with("test-token")

    assert http_mock.call_count == 2

    request = http_mock.call_args_list[1].args[0]

    assert request.get_header("Authorization") == "Bearer refreshed-token"


def test_unauthorized_retry_is_bounded(
    client: subscriptions.SubscriptionClient,
    manager: Mock,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = [
        http_error(401),
        http_error(401),
    ]

    with pytest.raises(
        subscriptions.SubscriptionHTTPError,
    ) as error:
        client.delete_subscription(
            SUBSCRIPTION_ID,
            expected_user_id=OWNER_ID,
        )

    assert error.value.status_code == 401
    assert http_mock.call_count == 2

    manager.refresh_after_unauthorized.assert_called_once()


def test_owner_identity_mismatch(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    with pytest.raises(
        subscriptions.SubscriptionError,
        match="owner identity mismatch",
    ):
        client.delete_subscription(
            SUBSCRIPTION_ID,
            expected_user_id="different-user",
        )

    http_mock.assert_not_called()


def test_refreshed_identity_mismatch(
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
        client.delete_subscription(
            SUBSCRIPTION_ID,
            expected_user_id=OWNER_ID,
        )

    http_mock.assert_called_once()


def test_rate_limit(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = http_error(
        429,
        {"Ratelimit-Reset": "1797350460"},
    )

    with pytest.raises(
        subscriptions.SubscriptionHTTPError,
    ) as error:
        client.delete_subscription(
            SUBSCRIPTION_ID,
            expected_user_id=OWNER_ID,
        )

    assert error.value.status_code == 429
    assert error.value.rate_limit_reset == 1797350460


def test_service_unavailable(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = http_error(503)

    with pytest.raises(
        subscriptions.SubscriptionHTTPError,
    ) as error:
        client.delete_subscription(
            SUBSCRIPTION_ID,
            expected_user_id=OWNER_ID,
        )

    assert error.value.status_code == 503


@pytest.mark.parametrize(
    "subscription_id",
    ["", " ", " padded "],
)
def test_invalid_subscription_id(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
    subscription_id: str,
) -> None:
    with pytest.raises(ValueError):
        client.delete_subscription(
            subscription_id,
            expected_user_id=OWNER_ID,
        )

    http_mock.assert_not_called()


def test_invalid_owner(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    with pytest.raises(ValueError):
        client.delete_subscription(
            SUBSCRIPTION_ID,
            expected_user_id="",
        )

    http_mock.assert_not_called()


def test_network_failure(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = URLError("Controlled network failure.")

    with pytest.raises(
        subscriptions.SubscriptionError,
    ):
        client.delete_subscription(
            SUBSCRIPTION_ID,
            expected_user_id=OWNER_ID,
        )


def test_unexpected_status(
    client: subscriptions.SubscriptionClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = response(200)

    with pytest.raises(
        subscriptions.SubscriptionError,
    ):
        client.delete_subscription(
            SUBSCRIPTION_ID,
            expected_user_id=OWNER_ID,
        )
