import json
import time
from dataclasses import dataclass, field
from threading import Lock
from urllib.parse import urlencode
from urllib.request import Request

from src.ingestion.oauth import (
    TOKEN_FILE,
    TOKEN_URL,
    OAuthError,
    OAuthHTTPError,
    load_client_id,
    request_json,
    save_tokens,
    validate_access_token,
)

VALIDATION_INTERVAL_SECONDS = 3600


@dataclass(frozen=True)
class TokenSession:
    access_token: str = field(repr=False)
    user_id: str = field(repr=False)


def load_tokens() -> dict[str, str]:
    try:
        tokens = json.loads(TOKEN_FILE.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        raise OAuthError("Local token file is missing or invalid.") from None

    if not isinstance(tokens, dict):
        raise OAuthError("Invalid token file structure.")

    for key in ("access_token", "refresh_token"):
        if not isinstance(tokens.get(key), str) or not tokens[key]:
            raise OAuthError("Required token is missing.")

    return {
        "access_token": tokens["access_token"],
        "refresh_token": tokens["refresh_token"],
    }


class TokenManager:
    def __init__(self) -> None:
        self._client_id = load_client_id()
        self._session: TokenSession | None = None
        self._last_validation = 0.0
        self._lock = Lock()

    @property
    def client_id(self) -> str:
        return self._client_id

    def _validate(self, access_token: str) -> TokenSession:
        result = validate_access_token(
            self._client_id,
            access_token,
        )

        user_id = result.get("user_id")

        if not isinstance(user_id, str) or not user_id:
            raise OAuthError("Invalid token user identity.")

        self._session = TokenSession(
            access_token=access_token,
            user_id=user_id,
        )

        self._last_validation = time.monotonic()

        return self._session

    def _refresh(self) -> TokenSession:
        self._session = None
        tokens = load_tokens()

        parameters = {
            "client_id": self._client_id,
            "grant_type": "refresh_token",
            "refresh_token": tokens["refresh_token"],
        }

        request = Request(
            TOKEN_URL,
            data=urlencode(parameters).encode("ascii"),
            headers={
                "Content-Type": "application/x-www-form-urlencoded",
            },
            method="POST",
        )

        try:
            refreshed = request_json(request)
        except OAuthHTTPError as error:
            if error.status_code in {400, 401}:
                raise OAuthError("Token refresh rejected. Reauthorization required.") from None

            raise

        save_tokens(refreshed)

        return self._validate(refreshed["access_token"])

    def get_session(self) -> TokenSession:
        with self._lock:
            elapsed = time.monotonic() - self._last_validation

            if self._session is not None and elapsed < VALIDATION_INTERVAL_SECONDS:
                return self._session

            self._session = None
            tokens = load_tokens()

            try:
                return self._validate(tokens["access_token"])
            except OAuthHTTPError as error:
                if error.status_code != 401:
                    raise

                return self._refresh()

    def refresh_after_unauthorized(
        self,
        rejected_token: str,
    ) -> TokenSession:
        with self._lock:
            if self._session is not None and self._session.access_token != rejected_token:
                return self._session

            return self._refresh()
