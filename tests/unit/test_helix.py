import json
from io import BytesIO
from unittest.mock import Mock
from urllib.error import HTTPError, URLError
from urllib.parse import parse_qs, urlsplit

import pytest

from src.ingestion import helix
from src.ingestion.token_manager import TokenManager, TokenSession


def stream_record(**overrides: object) -> dict:
    record = {
        "id": "9001",
        "user_id": "1001",
        "game_id": "5001",
        "viewer_count": 1500,
        "started_at": "2026-12-15T17:00:00Z",
        "type": "live",
        "user_name": "Synthetic Creator",
        "title": "Synthetic Stream",
    }

    record.update(overrides)
    return record


def api_response(*records: object) -> BytesIO:
    return BytesIO(json.dumps({"data": list(records), "pagination": {}}).encode("utf-8"))


def http_error(
    status: int,
    headers: dict[str, str] | None = None,
) -> HTTPError:
    return HTTPError(
        url="https://api.twitch.tv/helix/streams",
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
        user_id="test-user",
    )

    mock.refresh_after_unauthorized.return_value = TokenSession(
        access_token="refreshed-token",
        user_id="test-user",
    )

    return mock


@pytest.fixture
def http_mock(monkeypatch: pytest.MonkeyPatch) -> Mock:
    mock = Mock(side_effect=AssertionError("Unexpected HTTP request"))

    monkeypatch.setattr(helix, "urlopen", mock)

    return mock


@pytest.fixture
def client(manager: Mock) -> helix.HelixClient:
    return helix.HelixClient(manager)


def test_get_streams(
    client: helix.HelixClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = api_response(stream_record())

    result = client.get_streams(["1001", "1002", "1001"])

    assert set(result) == {"1001"}
    assert result["1001"] == helix.LiveStream(
        channel_id="1001",
        stream_id="9001",
        category_id="5001",
        viewer_count=1500,
        started_at="2026-12-15T17:00:00Z",
    )

    request = http_mock.call_args.args[0]
    params = parse_qs(urlsplit(request.full_url).query)
    headers = {key.lower(): value for key, value in request.header_items()}

    assert params["user_id"] == ["1001", "1002"]
    assert params["first"] == ["100"]
    assert headers["authorization"] == "Bearer test-token"
    assert headers["client-id"] == "test-client"
    assert http_mock.call_args.kwargs["timeout"] == 15

    assert not hasattr(result["1001"], "user_name")
    assert not hasattr(result["1001"], "title")


def test_empty_stream_response(
    client: helix.HelixClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = api_response()

    assert client.get_streams(["1001"]) == {}


@pytest.mark.parametrize(
    "channel_ids",
    [
        [],
        ["invalid"],
        [""],
        [str(i) for i in range(101)],
    ],
)
def test_invalid_channel_ids(
    client: helix.HelixClient,
    http_mock: Mock,
    channel_ids: list[str],
) -> None:
    with pytest.raises(ValueError):
        client.get_streams(channel_ids)

    http_mock.assert_not_called()


def test_refresh_on_unauthorized(
    client: helix.HelixClient,
    manager: Mock,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = [
        http_error(401),
        api_response(stream_record()),
    ]

    result = client.get_streams(["1001"])

    assert "1001" in result
    assert http_mock.call_count == 2

    manager.refresh_after_unauthorized.assert_called_once_with("test-token")

    request = http_mock.call_args_list[1].args[0]

    assert request.get_header("Authorization") == ("Bearer refreshed-token")


def test_unauthorized_retry_is_bounded(
    client: helix.HelixClient,
    manager: Mock,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = [
        http_error(401),
        http_error(401),
    ]

    with pytest.raises(helix.HelixHTTPError) as error:
        client.get_streams(["1001"])

    assert error.value.status_code == 401
    assert http_mock.call_count == 2
    manager.refresh_after_unauthorized.assert_called_once()


@pytest.mark.parametrize(
    ("status", "headers", "expected_reset"),
    [
        (429, {"Ratelimit-Reset": "1797350460"}, 1797350460),
        (429, {}, None),
        (503, {}, None),
    ],
)
def test_http_errors(
    client: helix.HelixClient,
    manager: Mock,
    http_mock: Mock,
    status: int,
    headers: dict[str, str],
    expected_reset: int | None,
) -> None:
    http_mock.side_effect = http_error(status, headers)

    with pytest.raises(helix.HelixHTTPError) as error:
        client.get_streams(["1001"])

    assert error.value.status_code == status
    assert error.value.rate_limit_reset == expected_reset

    manager.refresh_after_unauthorized.assert_not_called()


def test_network_error(
    client: helix.HelixClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = URLError("Synthetic network error")

    with pytest.raises(helix.HelixError):
        client.get_streams(["1001"])


def test_invalid_json(
    client: helix.HelixClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = BytesIO(b"invalid-json")

    with pytest.raises(helix.HelixError):
        client.get_streams(["1001"])


@pytest.mark.parametrize(
    "response",
    [
        [],
        {"data": {}, "pagination": {}},
        {"data": [], "pagination": []},
        {"data": [], "pagination": {"cursor": 123}},
    ],
)
def test_invalid_response_structure(
    client: helix.HelixClient,
    http_mock: Mock,
    response: object,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = BytesIO(json.dumps(response).encode("utf-8"))

    with pytest.raises(helix.HelixError):
        client.get_streams(["1001"])


@pytest.mark.parametrize(
    "record",
    [
        None,
        stream_record(user_id="9999"),
        stream_record(id=""),
        stream_record(game_id=None),
        stream_record(viewer_count=-1),
        stream_record(viewer_count=True),
        stream_record(started_at=""),
        stream_record(type="unknown"),
    ],
)
def test_invalid_stream_record(
    client: helix.HelixClient,
    http_mock: Mock,
    record: object,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = api_response(record)

    with pytest.raises(helix.HelixError):
        client.get_streams(["1001"])


def test_duplicate_stream_record(
    client: helix.HelixClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = None
    http_mock.return_value = api_response(
        stream_record(),
        stream_record(),
    )

    with pytest.raises(helix.HelixError):
        client.get_streams(["1001"])


def test_filtered_response_with_cursor(
    client: helix.HelixClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = None

    http_mock.return_value = BytesIO(
        json.dumps(
            {
                "data": [stream_record()],
                "pagination": {"cursor": "valid-cursor"},
            }
        ).encode("utf-8")
    )

    result = client.get_streams(["1001", "1002"])

    assert set(result) == {"1001"}
    assert http_mock.call_count == 1


def test_stream_category_name(
    client: helix.HelixClient,
    http_mock: Mock,
) -> None:
    http_mock.side_effect = None

    http_mock.return_value = api_response(
        stream_record(
            game_name="Just Chatting",
        )
    )

    result = client.get_streams(["1001"])

    assert result["1001"].category_id == "5001"
    assert result["1001"].category_name == "Just Chatting"
