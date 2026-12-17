from collections.abc import Sequence
from dataclasses import dataclass, field

MAX_MONITORED_CREATORS = 10

DISCOVERY_INTERVAL_SECONDS = 60

PREFERRED_CATEGORY_GROUPS = (
    frozenset({"just chatting"}),
    frozenset({"irl", "travel & outdoors"}),
)

PREFERRED_CATEGORY_NAMES = (
    "Just Chatting",
    "IRL",
    "Travel & Outdoors",
)


@dataclass(frozen=True)
class LiveCandidate:
    channel_id: str = field(repr=False)
    user_login: str = field(repr=False)
    stream_id: str
    category_id: str | None
    category_name: str
    viewer_count: int
    language: str


def select_creators(
    active: Sequence[LiveCandidate],
    candidates: Sequence[LiveCandidate],
    *,
    limit: int = MAX_MONITORED_CREATORS,
) -> tuple[LiveCandidate, ...]:
    if not 1 <= limit <= MAX_MONITORED_CREATORS:
        raise ValueError("Invalid creator limit.")

    retained = {creator.channel_id: creator for creator in active if creator.language == "en"}

    if len(retained) > limit:
        raise ValueError("Active creator count exceeds the limit.")

    selected = list(retained.values())
    selected_ids = set(retained)

    available: dict[str, LiveCandidate] = {}

    for creator in candidates:
        if creator.language != "en":
            continue

        if creator.channel_id in selected_ids:
            continue

        available[creator.channel_id] = creator

    ranked = sorted(
        available.values(),
        key=lambda creator: (
            -creator.viewer_count,
            creator.channel_id,
        ),
    )

    for category_group in PREFERRED_CATEGORY_GROUPS:
        if len(selected) >= limit:
            break

        if any(creator.category_name.casefold() in category_group for creator in selected):
            continue

        preferred = next(
            (
                creator
                for creator in ranked
                if creator.channel_id not in selected_ids
                and creator.category_name.casefold() in category_group
            ),
            None,
        )

        if preferred is not None:
            selected.append(preferred)
            selected_ids.add(preferred.channel_id)

    for creator in ranked:
        if len(selected) >= limit:
            break

        if creator.channel_id not in selected_ids:
            selected.append(creator)
            selected_ids.add(creator.channel_id)

    return tuple(selected)
