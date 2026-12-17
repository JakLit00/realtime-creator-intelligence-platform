import base64
import hashlib
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import Mock
from urllib.parse import parse_qs, urlsplit

import pytest

from src.ingestion import oauth, token_manager

CLIENT_ID = "test-client"
USER_ID = "test-user"
ACCESS_TOKEN = "test-access-token"
REFRESH_TOKEN = "test-refresh-token"

NEW_TOKENS = {
    "access_token": "new-test-access-token",
    "refresh_token": "new-test-refresh-token",
}


def valid_response() -> dict[str, object]:
    return {
        "client_id": CLIENT_ID,
        "user_id": USER_ID,
        "scopes": ["user:read:chat"],
        "expires_in": 3600,
    }


@pytest.fixture(autouse=True)
def isolated_secrets(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client_file = tmp_path / "client_id.txt"
    token_file = tmp_path / "twitch_state" / "tokens.json"

    client_file.write_text(CLIENT_ID, encoding="ascii")

    monkeypatch.setattr(oauth, "SECRETS_DIR", tmp_path)
    monkeypatch.setattr(oauth, "CLIENT_ID_FILE", client_file)
    monkeypatch.setattr(oauth, "TOKEN_FILE", token_file)
    monkeypatch.setattr(token_manager, "TOKEN_FILE", token_file)

    monkeypatch.setattr(
        oauth,
        "urlopen",
        Mock(side_effect=AssertionError("Network access forbidden")),
    )


@pytest.fixture
def stored_tokens() -> None:
    oauth.save_tokens(
        {
            "access_token": ACCESS_TOKEN,
            "refresh_token": REFRESH_TOKEN,
        }
    )


@pytest.fixture
def api_mock(monkeypatch: pytest.MonkeyPatch) -> Mock:
    api = Mock(return_value=valid_response())

    monkeypatch.setattr(oauth, "request_json", api)
    monkeypatch.setattr(token_manager, "request_json", api)

    return api


def test_generate_pkce() -> None:
    verifier, challenge = oauth.generate_pkce()

    expected = (
        base64.urlsafe_b64encode(hashlib.sha256(verifier.encode("ascii")).digest())
        .decode("ascii")
        .rstrip("=")
    )

    assert 43 <= len(verifier) <= 128
    assert challenge == expected
    assert oauth.generate_pkce()[0] != verifier


def test_authorization_url() -> None:
    url = oauth.build_authorization_url(
        CLIENT_ID,
        "test-challenge",
        "test-state",
    )

    parsed = urlsplit(url)
    params = parse_qs(parsed.query)

    assert parsed.scheme == "https"
    assert parsed.netloc == "id.twitch.tv"
    assert params["client_id"] == [CLIENT_ID]
    assert params["response_type"] == ["code"]
    assert params["scope"] == ["user:read:chat"]
    assert params["state"] == ["test-state"]
    assert params["code_challenge"] == ["test-challenge"]
    assert params["code_challenge_method"] == ["S256"]
    assert params["redirect_uri"] == [oauth.REDIRECT_URI]
    assert "client_secret" not in params


def test_token_exchange(api_mock: Mock) -> None:
    api_mock.return_value = NEW_TOKENS

    result = oauth.exchange_authorization_code(
        CLIENT_ID,
        "test-code",
        "test-verifier",
    )

    request = api_mock.call_args.args[0]
    params = parse_qs(request.data.decode("ascii"))

    assert result == NEW_TOKENS
    assert request.full_url == oauth.TOKEN_URL
    assert request.get_method() == "POST"
    assert params["grant_type"] == ["authorization_code"]
    assert params["code"] == ["test-code"]
    assert params["code_verifier"] == ["test-verifier"]
    assert "client_secret" not in params


def test_valid_access_token(api_mock: Mock) -> None:
    result = oauth.validate_access_token(
        CLIENT_ID,
        ACCESS_TOKEN,
    )

    assert result["user_id"] == USER_ID
    api_mock.assert_called_once()


@pytest.mark.parametrize(
    "updates",
    [
        {"client_id": "wrong-client"},
        {"scopes": []},
        {"scopes": ["user:read:chat", "user:write:chat"]},
        {"user_id": None},
        {"expires_in": 0},
        {"expires_in": -1},
    ],
)
def test_invalid_access_token(
    api_mock: Mock,
    updates: dict[str, object],
) -> None:
    response = valid_response()
    response.update(updates)
    api_mock.return_value = response

    with pytest.raises(oauth.OAuthError):
        oauth.validate_access_token(
            CLIENT_ID,
            ACCESS_TOKEN,
        )


def test_token_storage(stored_tokens: None) -> None:
    assert token_manager.load_tokens() == {
        "access_token": ACCESS_TOKEN,
        "refresh_token": REFRESH_TOKEN,
    }


def test_missing_token_file() -> None:
    with pytest.raises(oauth.OAuthError):
        token_manager.load_tokens()


def test_invalid_token_file() -> None:
    oauth.TOKEN_FILE.parent.mkdir(parents=True, exist_ok=True)

    oauth.TOKEN_FILE.write_text(
        "invalid-json",
        encoding="utf-8",
    )

    with pytest.raises(oauth.OAuthError):
        token_manager.load_tokens()


def test_session_cache(
    stored_tokens: None,
    api_mock: Mock,
) -> None:
    manager = token_manager.TokenManager()

    first = manager.get_session()
    second = manager.get_session()

    assert first is second
    api_mock.assert_called_once()
    assert ACCESS_TOKEN not in repr(first)
    assert USER_ID not in repr(first)


def test_hourly_validation(
    stored_tokens: None,
    api_mock: Mock,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = Mock(return_value=100.0)

    monkeypatch.setattr(
        token_manager,
        "time",
        SimpleNamespace(monotonic=clock),
    )

    manager = token_manager.TokenManager()
    manager.get_session()

    clock.return_value = 3699.0
    manager.get_session()

    assert api_mock.call_count == 1

    clock.return_value = 3700.0
    manager.get_session()

    assert api_mock.call_count == 2


def test_refresh_expired_token(
    stored_tokens: None,
    api_mock: Mock,
) -> None:
    api_mock.side_effect = [
        oauth.OAuthHTTPError(401),
        NEW_TOKENS,
        valid_response(),
    ]

    manager = token_manager.TokenManager()
    session = manager.get_session()

    assert session.access_token == NEW_TOKENS["access_token"]
    assert token_manager.load_tokens() == NEW_TOKENS
    assert api_mock.call_count == 3

    refresh_request = api_mock.call_args_list[1].args[0]
    params = parse_qs(refresh_request.data.decode("ascii"))

    assert params["grant_type"] == ["refresh_token"]
    assert params["refresh_token"] == [REFRESH_TOKEN]
    assert params["client_id"] == [CLIENT_ID]
    assert "client_secret" not in params


def test_refresh_after_unauthorized(
    stored_tokens: None,
    api_mock: Mock,
) -> None:
    api_mock.side_effect = [
        valid_response(),
        NEW_TOKENS,
        valid_response(),
    ]

    manager = token_manager.TokenManager()
    manager.get_session()

    refreshed = manager.refresh_after_unauthorized(ACCESS_TOKEN)

    assert refreshed.access_token == NEW_TOKENS["access_token"]
    assert token_manager.load_tokens() == NEW_TOKENS

    repeated = manager.refresh_after_unauthorized(ACCESS_TOKEN)

    assert repeated is refreshed
    assert api_mock.call_count == 3


@pytest.mark.parametrize("status_code", [400, 401])
def test_refresh_rejected(
    stored_tokens: None,
    api_mock: Mock,
    status_code: int,
) -> None:
    api_mock.side_effect = [
        oauth.OAuthHTTPError(401),
        oauth.OAuthHTTPError(status_code),
    ]

    manager = token_manager.TokenManager()

    with pytest.raises(
        oauth.OAuthError,
        match="Reauthorization required",
    ):
        manager.get_session()

    assert token_manager.load_tokens()["refresh_token"] == REFRESH_TOKEN


def test_server_error_does_not_trigger_refresh(
    stored_tokens: None,
    api_mock: Mock,
) -> None:
    api_mock.side_effect = oauth.OAuthHTTPError(503)

    manager = token_manager.TokenManager()

    with pytest.raises(oauth.OAuthHTTPError) as error:
        manager.get_session()

    assert error.value.status_code == 503
    api_mock.assert_called_once()
