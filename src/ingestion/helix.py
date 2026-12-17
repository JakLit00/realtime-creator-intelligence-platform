import json
from dataclasses import dataclass
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from src.ingestion.token_manager import TokenManager

HELIX_BASE_URL = "https://api.twitch.tv/helix"
HTTP_TIMEOUT = 15
MAX_CHANNELS = 100
POLL_INTERVAL_SECONDS = 30


class HelixError(RuntimeError):
    pass


class HelixHTTPError(HelixError):
    def __init__(
        self,
        status_code: int,
        rate_limit_reset: int | None = None,
    ) -> None:
        self.status_code = status_code
        self.rate_limit_reset = rate_limit_reset

        super().__init__(f"Helix request failed: HTTP {status_code}.")


@dataclass(frozen=True)
class LiveStream:
    channel_id: str
    stream_id: str
    category_id: str | None
    viewer_count: int
    started_at: str
    category_name: str | None = None


class HelixClient:
    def __init__(self, token_manager: TokenManager) -> None:
        self._token_manager = token_manager

    def _request(
        self,
        path: str,
        parameters: list[tuple[str, str]],
        access_token: str,
    ) -> dict:
        url = f"{HELIX_BASE_URL}/{path}?{urlencode(parameters)}"

        request = Request(
            url,
            headers={
                "Authorization": f"Bearer {access_token}",
                "Client-Id": self._token_manager.client_id,
                "Accept": "application/json",
            },
            method="GET",
        )

        try:
            with urlopen(request, timeout=HTTP_TIMEOUT) as response:
                result = json.load(response)

        except HTTPError as error:
            reset = error.headers.get("Ratelimit-Reset", "")

            raise HelixHTTPError(
                status_code=error.code,
                rate_limit_reset=int(reset) if reset.isdigit() else None,
            ) from None

        except (URLError, TimeoutError, ValueError):
            raise HelixError("Helix request failed.") from None

        if not isinstance(result, dict):
            raise HelixError("Invalid Helix response.")

        return result

    def _get(
        self,
        path: str,
        parameters: list[tuple[str, str]],
    ) -> dict:
        session = self._token_manager.get_session()

        try:
            return self._request(
                path,
                parameters,
                session.access_token,
            )

        except HelixHTTPError as error:
            if error.status_code != 401:
                raise

        refreshed = self._token_manager.refresh_after_unauthorized(session.access_token)

        return self._request(
            path,
            parameters,
            refreshed.access_token,
        )

    def get_streams(
        self,
        channel_ids: list[str],
    ) -> dict[str, LiveStream]:
        if not channel_ids or len(channel_ids) > MAX_CHANNELS:
            raise ValueError("Invalid number of channels.")

        if any(not channel_id.isdigit() for channel_id in channel_ids):
            raise ValueError("Invalid channel identifier.")

        unique_ids = list(dict.fromkeys(channel_ids))

        parameters = [("user_id", channel_id) for channel_id in unique_ids]

        parameters.append(("first", str(MAX_CHANNELS)))

        response = self._get("streams", parameters)

        data = response.get("data")
        pagination = response.get("pagination")

        if not isinstance(data, list) or not isinstance(pagination, dict):
            raise HelixError("Invalid stream response structure.")

        if "cursor" in pagination and not isinstance(pagination["cursor"], str):
            raise HelixError("Invalid pagination cursor.")

        streams: dict[str, LiveStream] = {}

        for item in data:
            if not isinstance(item, dict):
                raise HelixError("Invalid stream record.")

            channel_id = item.get("user_id")
            stream_id = item.get("id")
            category_id = item.get("game_id")
            category_name = item.get("game_name")
            viewer_count = item.get("viewer_count")
            started_at = item.get("started_at")

            if (
                not isinstance(channel_id, str)
                or channel_id not in unique_ids
                or channel_id in streams
                or not isinstance(stream_id, str)
                or not stream_id
                or not isinstance(category_id, str)
                or (category_name is not None and not isinstance(category_name, str))
                or type(viewer_count) is not int
                or viewer_count < 0
                or not isinstance(started_at, str)
                or not started_at
                or item.get("type") != "live"
            ):
                raise HelixError("Invalid stream record.")

            streams[channel_id] = LiveStream(
                channel_id=channel_id,
                stream_id=stream_id,
                category_id=category_id or None,
                viewer_count=viewer_count,
                started_at=started_at,
                category_name=(category_name or None if category_id else None),
            )

        return streams
