from dataclasses import replace
from datetime import UTC, datetime, timedelta

import pytest

from src.ingestion.creator_rotation import (
    TrackedCreator,
    reconcile_creators,
)
from src.ingestion.creator_selection import LiveCandidate

NOW = datetime(
    2026,
    12,
    17,
    12,
    0,
    tzinfo=UTC,
)


def candidate(
    identifier: int,
    category: str = "Counter-Strike 2",
    viewers: int = 1000,
) -> LiveCandidate:
    return LiveCandidate(
        channel_id=str(identifier),
        user_login=f"creator_{identifier}",
        stream_id=f"stream_{identifier}",
        category_id="100",
        category_name=category,
        viewer_count=viewers,
        language="en",
    )


def test_initial_creator_selection() -> None:
    result = reconcile_creators(
        [],
        [],
        [candidate(index) for index in range(1, 21)],
        NOW,
    )

    assert result.live_count == 10
    assert result.grace_count == 0
    assert len(result.added) == 10


def test_offline_creator_keeps_slot() -> None:
    result = reconcile_creators(
        [TrackedCreator(candidate(1))],
        [],
        [candidate(2)],
        NOW,
        limit=1,
    )

    assert result.channel_ids == ("1",)
    assert result.offline_started == ("1",)
    assert result.grace_count == 1
    assert result.expired == ()
    assert result.added == ()


def test_grace_period_not_expired() -> None:
    result = reconcile_creators(
        [
            TrackedCreator(
                candidate(1),
                offline_since=NOW,
            )
        ],
        [],
        [candidate(2)],
        NOW + timedelta(seconds=299),
        limit=1,
    )

    assert result.channel_ids == ("1",)
    assert result.grace_count == 1
    assert result.removed == ()


def test_grace_expiration_replaces_creator() -> None:
    result = reconcile_creators(
        [
            TrackedCreator(
                candidate(1),
                offline_since=NOW,
            )
        ],
        [],
        [candidate(2)],
        NOW + timedelta(seconds=300),
        limit=1,
    )

    assert result.channel_ids == ("2",)
    assert result.expired == ("1",)
    assert result.removed == ("1",)
    assert result.added == ("2",)


def test_reconnect_within_grace_period() -> None:
    creator = candidate(1)

    result = reconcile_creators(
        [
            TrackedCreator(
                creator,
                offline_since=NOW,
            )
        ],
        [creator],
        [candidate(2)],
        NOW + timedelta(seconds=120),
        limit=1,
    )

    assert result.channel_ids == ("1",)
    assert result.resumed == ("1",)
    assert result.live_count == 1
    assert result.grace_count == 0
    assert result.added == ()
    assert result.removed == ()


def test_reconnect_with_changed_stream_id() -> None:
    original = candidate(1)

    restarted = replace(
        original,
        stream_id="new-stream",
    )

    result = reconcile_creators(
        [
            TrackedCreator(
                original,
                offline_since=NOW,
            )
        ],
        [restarted],
        [],
        NOW + timedelta(seconds=180),
    )

    assert result.resumed == ("1",)

    assert result.tracked[0].candidate.stream_id == "new-stream"


def test_other_creators_are_not_removed() -> None:
    active = candidate(2)

    result = reconcile_creators(
        [
            TrackedCreator(
                candidate(1),
                offline_since=NOW,
            ),
            TrackedCreator(active),
        ],
        [active],
        [candidate(3)],
        NOW + timedelta(seconds=300),
        limit=2,
    )

    assert set(result.channel_ids) == {
        "2",
        "3",
    }

    assert result.removed == ("1",)


def test_no_repeated_offline_transition() -> None:
    result = reconcile_creators(
        [
            TrackedCreator(
                candidate(1),
                offline_since=NOW,
            )
        ],
        [],
        [],
        NOW + timedelta(seconds=60),
    )

    assert result.offline_started == ()
    assert result.grace_count == 1


def test_reserved_creator_does_not_count_as_live_category() -> None:
    result = reconcile_creators(
        [
            TrackedCreator(
                candidate(1, "IRL"),
                offline_since=NOW,
            )
        ],
        [],
        [
            candidate(2, "IRL", 100),
            candidate(3, viewers=10000),
        ],
        NOW + timedelta(seconds=60),
        limit=2,
    )

    assert result.channel_ids == ("1", "2")
    assert result.grace_count == 1
    assert result.live_count == 1


def test_stale_discovery_does_not_restore_expired_creator() -> None:
    result = reconcile_creators(
        [
            TrackedCreator(
                candidate(1),
                offline_since=NOW,
            )
        ],
        [],
        [
            candidate(1, viewers=10000),
            candidate(2),
        ],
        NOW + timedelta(seconds=300),
        limit=1,
    )

    assert result.channel_ids == ("2",)
    assert result.expired == ("1",)


def test_language_change_removes_creator() -> None:
    creator = candidate(1)

    changed = replace(
        creator,
        language="es",
    )

    result = reconcile_creators(
        [TrackedCreator(creator)],
        [changed],
        [candidate(2)],
        NOW,
        limit=1,
    )

    assert result.language_changed == ("1",)
    assert result.channel_ids == ("2",)


def test_unexpected_confirmed_creator() -> None:
    with pytest.raises(
        ValueError,
        match="Unexpected confirmed creator",
    ):
        reconcile_creators(
            [TrackedCreator(candidate(1))],
            [candidate(2)],
            [],
            NOW,
        )
