from datetime import UTC, datetime, timedelta
from typing import Any

from src.dashboard.categories import (
    build_category_periods,
    category_distribution,
    category_label,
    latest_category,
)
from src.dashboard.repository import AUDIENCE_PROJECTION

BASE = datetime(2026, 12, 17, 12, tzinfo=UTC)
MINUTE = timedelta(minutes=1)

CATALOG = {
    "509658": "Just Chatting",
    "509672": "IRL",
}


def observation(
    minute: int,
    category_id: str | None = "509658",
    *,
    status: str = "ONLINE",
) -> dict[str, Any]:
    start = BASE + minute * MINUTE

    return {
        "window_start": start,
        "window_end": start + MINUTE,
        "last_observed_at": start + timedelta(seconds=30),
        "status": status,
        "category_id": category_id,
    }


def test_latest_category() -> None:
    rows = [
        observation(0),
        observation(1, "509672"),
    ]

    assert latest_category(rows, CATALOG) == "IRL"


def test_latest_offline_status() -> None:
    rows = [
        observation(0),
        observation(1, None, status="OFFLINE"),
    ]

    assert latest_category(rows, CATALOG) == "Offline"


def test_unknown_category_name() -> None:
    assert (
        category_label(
            "ONLINE",
            "123456",
            CATALOG,
        )
        == "Category 123456 (name unavailable)"
    )


def test_consecutive_category_periods() -> None:
    periods = build_category_periods(
        [
            observation(0),
            observation(1),
            observation(2, "509672"),
            observation(3, "509672"),
        ]
    )

    assert len(periods) == 2

    assert periods[0].category_id == "509658"
    assert periods[0].observed_minutes == 2

    assert periods[1].category_id == "509672"
    assert periods[1].observed_minutes == 2


def test_missing_minute_splits_periods() -> None:
    periods = build_category_periods(
        [
            observation(0),
            observation(2),
        ]
    )

    assert len(periods) == 2
    assert sum(period.observed_minutes for period in periods) == 2


def test_mixed_category_observations() -> None:
    periods = build_category_periods(
        [
            observation(0),
            observation(0, "509672"),
        ]
    )

    assert len(periods) == 1
    assert periods[0].kind == "MIXED"
    assert periods[0].category_id is None


def test_distribution_excludes_ambiguous_minutes() -> None:
    periods = build_category_periods(
        [
            observation(0),
            observation(1),
            observation(2, "509672"),
            observation(3, None, status="OFFLINE"),
            observation(4, None),
            observation(5),
            observation(5, "509672"),
        ]
    )

    assert category_distribution(periods) == {
        "509658": 2,
        "509672": 1,
    }


def test_latest_ambiguous_observation() -> None:
    rows = [
        observation(0),
        observation(0, "509672"),
    ]

    assert latest_category(rows, CATALOG) == "Mixed observations"


def test_category_is_included_in_projection() -> None:
    assert AUDIENCE_PROJECTION["category_id"] == 1
