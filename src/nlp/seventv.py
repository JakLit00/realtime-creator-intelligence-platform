import json
from dataclasses import dataclass
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import Request, urlopen

API_BASE_URL = "https://api.7tv.app/v3"
HTTP_TIMEOUT = 10
MAX_RESPONSE_BYTES = 16 * 1024 * 1024
MAX_EMOTES_PER_SET = 10000


class SevenTVError(RuntimeError):
    pass


class SevenTVHTTPError(SevenTVError):
    def __init__(self, status_code: int) -> None:
        self.status_code = status_code
        super().__init__(f"7TV request failed: HTTP {status_code}.")


@dataclass(frozen=True)
class SevenTVEmote:
    emote_id: str | None
    alias: str
    canonical_name: str | None


def valid_identifier(value: object) -> bool:
    return isinstance(value, str) and 1 <= len(value) <= 64 and value.isascii() and value.isalnum()


def valid_name(value: object) -> bool:
    return (
        isinstance(value, str)
        and 1 <= len(value) <= 128
        and value.isprintable()
        and not any(char.isspace() for char in value)
    )


def parse_emote_set(
    payload: object,
) -> dict[str, SevenTVEmote]:
    if not isinstance(payload, dict):
        raise SevenTVError("Invalid emote set.")

    records = payload.get("emotes")

    if not isinstance(records, list) or len(records) > MAX_EMOTES_PER_SET:
        raise SevenTVError("Invalid emote set entries.")

    emotes: dict[str, SevenTVEmote] = {}

    for record in records:
        if not isinstance(record, dict):
            continue

        emote_id = record.get("id")
        alias = record.get("name")

        if not valid_identifier(emote_id) or not valid_name(alias):
            continue

        data = record.get("data")

        canonical_name = data.get("name") if isinstance(data, dict) else None

        if not valid_name(canonical_name):
            canonical_name = None

        existing = emotes.get(alias)

        if existing is not None:
            if existing.emote_id != emote_id:
                emotes[alias] = SevenTVEmote(
                    emote_id=None,
                    alias=alias,
                    canonical_name=None,
                )

            continue

        emotes[alias] = SevenTVEmote(
            emote_id=emote_id,
            alias=alias,
            canonical_name=canonical_name,
        )

    return emotes


class SevenTVClient:
    def _get_json(self, path: str) -> dict[str, Any]:
        request = Request(
            f"{API_BASE_URL}/{path}",
            headers={
                "Accept": "application/json",
                "User-Agent": "CreatorIntelligence/1.0",
            },
            method="GET",
        )

        try:
            with urlopen(request, timeout=HTTP_TIMEOUT) as response:
                raw = response.read(MAX_RESPONSE_BYTES + 1)

        except HTTPError as error:
            raise SevenTVHTTPError(error.code) from None

        except (URLError, TimeoutError, OSError):
            raise SevenTVError("7TV request failed.") from None

        if len(raw) > MAX_RESPONSE_BYTES:
            raise SevenTVError("7TV response size exceeded.")

        try:
            payload = json.loads(raw)
        except ValueError:
            raise SevenTVError("Invalid 7TV JSON.") from None

        if not isinstance(payload, dict):
            raise SevenTVError("Invalid 7TV response.")

        return payload

    def get_global_emotes(self) -> dict[str, SevenTVEmote]:
        return parse_emote_set(self._get_json("emote-sets/global"))

    def get_channel_emotes(
        self,
        channel_id: str,
    ) -> dict[str, SevenTVEmote]:
        if not channel_id.isascii() or not channel_id.isdecimal() or len(channel_id) > 32:
            raise ValueError("Invalid Twitch channel identifier.")

        try:
            user = self._get_json(f"users/twitch/{channel_id}")

        except SevenTVHTTPError as error:
            if error.status_code == 404:
                return {}

            raise

        embedded_set = user.get("emote_set")
        set_id = user.get("emote_set_id")

        if isinstance(embedded_set, dict):
            if set_id is not None and embedded_set.get("id") != set_id:
                raise SevenTVError("Emote set identity mismatch.")

            return parse_emote_set(embedded_set)

        if set_id is None:
            return {}

        if not valid_identifier(set_id):
            raise SevenTVError("Invalid emote set identifier.")

        payload = self._get_json(f"emote-sets/{set_id}")

        if payload.get("id") != set_id:
            raise SevenTVError("Emote set identity mismatch.")

        return parse_emote_set(payload)
