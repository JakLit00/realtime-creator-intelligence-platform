from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from src.ingestion.creator_selection import (
    MAX_MONITORED_CREATORS,
    LiveCandidate,
    select_creators,
)

RECONNECT_GRACE_SECONDS = 300


@dataclass(frozen=True)
class TrackedCreator:
    candidate: LiveCandidate
    offline_since: datetime | None = None

    @property
    def channel_id(self) -> str:
        return self.candidate.channel_id

    @property
    def is_live(self) -> bool:
        return self.offline_since is None


@dataclass(frozen=True)
class RotationPlan:
    tracked: tuple[TrackedCreator, ...]
    added: tuple[str, ...]
    offline_started: tuple[str, ...]
    resumed: tuple[str, ...]
    expired: tuple[str, ...]
    language_changed: tuple[str, ...]

    @property
    def channel_ids(self) -> tuple[str, ...]:
        return tuple(creator.channel_id for creator in self.tracked)

    @property
    def removed(self) -> tuple[str, ...]:
        return (
            *self.expired,
            *self.language_changed,
        )

    @property
    def live_count(self) -> int:
        return sum(creator.is_live for creator in self.tracked)

    @property
    def grace_count(self) -> int:
        return len(self.tracked) - self.live_count


def reconcile_creators(
    previous: Sequence[TrackedCreator],
    confirmed_live: Sequence[LiveCandidate],
    candidates: Sequence[LiveCandidate],
    observed_at: datetime,
    *,
    limit: int = MAX_MONITORED_CREATORS,
    grace_seconds: int = RECONNECT_GRACE_SECONDS,
) -> RotationPlan:
    if observed_at.tzinfo is None or observed_at.utcoffset() is None:
        raise ValueError("Observation timestamp must be timezone aware.")

    if not 1 <= limit <= MAX_MONITORED_CREATORS:
        raise ValueError("Invalid creator limit.")

    if grace_seconds <= 0:
        raise ValueError("Invalid reconnect grace period.")

    previous_ids = {creator.channel_id for creator in previous}

    if len(previous_ids) != len(previous) or len(previous) > limit:
        raise ValueError("Invalid tracked creator state.")

    live_by_id = {creator.channel_id: creator for creator in confirmed_live}

    if len(live_by_id) != len(confirmed_live):
        raise ValueError("Duplicate live creator identifier.")

    if not set(live_by_id).issubset(previous_ids):
        raise ValueError("Unexpected confirmed creator.")

    retained = []
    offline_started = []
    resumed = []
    expired = []
    language_changed = []

    for tracked in previous:
        channel_id = tracked.channel_id
        live = live_by_id.get(channel_id)

        if tracked.offline_since is not None and observed_at < tracked.offline_since:
            raise ValueError("Observation precedes the offline timestamp.")

        if live is not None:
            if live.language != "en":
                language_changed.append(channel_id)
                continue

            if tracked.offline_since is not None:
                resumed.append(channel_id)

            retained.append(TrackedCreator(candidate=live))

            continue

        offline_since = tracked.offline_since

        if offline_since is None:
            offline_since = observed_at
            offline_started.append(channel_id)

        elapsed = (observed_at - offline_since).total_seconds()

        if elapsed >= grace_seconds:
            expired.append(channel_id)
            continue

        retained.append(
            TrackedCreator(
                candidate=tracked.candidate,
                offline_since=offline_since,
            )
        )

    active = [creator.candidate for creator in retained if creator.is_live]

    grace_count = sum(not creator.is_live for creator in retained)

    remaining_capacity = limit - grace_count

    available = [creator for creator in candidates if creator.channel_id not in previous_ids]

    added = []

    if len(retained) < limit:
        selected = select_creators(
            active,
            available,
            limit=remaining_capacity,
        )

        retained_ids = {creator.channel_id for creator in retained}

        for creator in selected:
            if creator.channel_id not in retained_ids:
                retained.append(
                    TrackedCreator(
                        candidate=creator,
                    )
                )

                added.append(creator.channel_id)
                retained_ids.add(creator.channel_id)

    return RotationPlan(
        tracked=tuple(retained),
        added=tuple(added),
        offline_started=tuple(offline_started),
        resumed=tuple(resumed),
        expired=tuple(expired),
        language_changed=tuple(language_changed),
    )
