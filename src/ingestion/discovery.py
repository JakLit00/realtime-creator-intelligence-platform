from collections.abc import Sequence

from src.ingestion.creator_selection import (
    MAX_MONITORED_CREATORS,
    PREFERRED_CATEGORY_NAMES,
    LiveCandidate,
)
from src.ingestion.helix import HelixClient, HelixError


def parse_candidates(
    response: dict,
) -> tuple[LiveCandidate, ...]:
    records = response.get("data")

    if not isinstance(records, list):
        raise HelixError("Invalid discovery response.")

    candidates: dict[str, LiveCandidate] = {}

    for record in records:
        if not isinstance(record, dict):
            raise HelixError("Invalid discovery record.")

        channel_id = record.get("user_id")
        user_login = record.get("user_login")
        stream_id = record.get("id")
        category_id = record.get("game_id")
        category_name = record.get("game_name")
        viewer_count = record.get("viewer_count")
        language = record.get("language")

        if (
            not isinstance(channel_id, str)
            or not channel_id.isascii()
            or not channel_id.isdecimal()
            or not isinstance(user_login, str)
            or not user_login.strip()
            or not isinstance(stream_id, str)
            or not stream_id
            or not isinstance(category_id, str)
            or not isinstance(category_name, str)
            or type(viewer_count) is not int
            or viewer_count < 0
            or not isinstance(language, str)
            or not language
            or record.get("type") != "live"
        ):
            raise HelixError("Invalid discovery record.")

        candidates[channel_id] = LiveCandidate(
            channel_id=channel_id,
            user_login=user_login,
            stream_id=stream_id,
            category_id=category_id or None,
            category_name=category_name,
            viewer_count=viewer_count,
            language=language,
        )

    return tuple(candidates.values())


class DiscoveryClient(HelixClient):
    def get_preferred_categories(self) -> dict[str, str]:
        response = self._get(
            "games",
            [("name", name) for name in PREFERRED_CATEGORY_NAMES],
        )

        records = response.get("data")

        if not isinstance(records, list):
            raise HelixError("Invalid category response.")

        categories: dict[str, str] = {}

        for record in records:
            if not isinstance(record, dict):
                raise HelixError("Invalid category record.")

            category_id = record.get("id")
            name = record.get("name")

            if (
                not isinstance(category_id, str)
                or not category_id.isascii()
                or not category_id.isdecimal()
                or not isinstance(name, str)
                or not name
            ):
                raise HelixError("Invalid category record.")

            categories[name.casefold()] = category_id

        return categories

    def discover(
        self,
        categories: dict[str, str],
    ) -> tuple[LiveCandidate, ...]:
        response = self._get(
            "streams",
            [
                ("language", "en"),
                ("type", "live"),
                ("first", "100"),
            ],
        )

        candidates = {creator.channel_id: creator for creator in parse_candidates(response)}

        for name in PREFERRED_CATEGORY_NAMES:
            category_id = categories.get(name.casefold())

            if category_id is None:
                continue

            response = self._get(
                "streams",
                [
                    ("language", "en"),
                    ("type", "live"),
                    ("game_id", category_id),
                    ("first", "20"),
                ],
            )

            for creator in parse_candidates(response):
                candidates[creator.channel_id] = creator

        return tuple(candidates.values())

    def get_active_creators(
        self,
        channel_ids: Sequence[str],
    ) -> tuple[LiveCandidate, ...]:
        if not channel_ids:
            return ()

        if len(channel_ids) > MAX_MONITORED_CREATORS:
            raise ValueError("Too many active creators.")

        if len(set(channel_ids)) != len(channel_ids):
            raise ValueError("Duplicate channel identifiers.")

        if any(
            not channel_id.isascii() or not channel_id.isdecimal() for channel_id in channel_ids
        ):
            raise ValueError("Invalid channel identifier.")

        response = self._get(
            "streams",
            [
                ("first", "100"),
                *[("user_id", channel_id) for channel_id in channel_ids],
            ],
        )

        pagination = response.get("pagination")

        if not isinstance(pagination, dict):
            raise HelixError("Invalid active creator response.")

        if "cursor" in pagination and not isinstance(pagination["cursor"], str):
            raise HelixError("Invalid active creator pagination cursor.")

        creators = parse_candidates(response)
        requested = set(channel_ids)

        if any(creator.channel_id not in requested for creator in creators):
            raise HelixError("Unexpected active creator identifier.")

        return creators
