import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

PROJECT_ROOT = Path(__file__).resolve().parents[2]

CREATORS_FILE = PROJECT_ROOT / "artifacts" / "emote_enrichment" / "creators.json"

MAX_CREATORS = 10


class DashboardConfigurationError(RuntimeError):
    pass


@dataclass(frozen=True)
class Creator:
    alias: str
    channel_id: str = field(repr=False)


def parse_creators(
    data: Any,
) -> tuple[Creator, ...]:
    if not isinstance(data, dict):
        raise DashboardConfigurationError("Invalid creator configuration.")

    records = data.get("creators")

    if not isinstance(records, list):
        raise DashboardConfigurationError("Creator list is missing.")

    if not 1 <= len(records) <= MAX_CREATORS:
        raise DashboardConfigurationError("Invalid creator count.")

    channels: list[tuple[int, str]] = []

    for record in records:
        if not isinstance(record, dict):
            raise DashboardConfigurationError("Invalid creator record.")

        channel_id = str(record.get("user_id", ""))
        rank = record.get("rank")

        if not channel_id.isascii() or not channel_id.isdecimal():
            raise DashboardConfigurationError("Invalid channel identifier.")

        if type(rank) is not int or rank < 1:
            raise DashboardConfigurationError("Invalid creator rank.")

        channels.append((rank, channel_id))

    if len({channel_id for _, channel_id in channels}) != len(channels):
        raise DashboardConfigurationError("Duplicate creator identifier.")

    if len({rank for rank, _ in channels}) != len(channels):
        raise DashboardConfigurationError("Duplicate creator rank.")

    channels.sort()

    return tuple(
        Creator(
            alias=f"Creator {index:02d}",
            channel_id=channel_id,
        )
        for index, (_, channel_id) in enumerate(
            channels,
            start=1,
        )
    )


def load_creators(
    path: Path = CREATORS_FILE,
) -> tuple[Creator, ...]:
    try:
        data = json.loads(
            path.read_text(
                encoding="utf-8-sig",
            ),
        )

    except (OSError, ValueError):
        raise DashboardConfigurationError(
            "Creator configuration is unavailable.",
        ) from None

    return parse_creators(data)
