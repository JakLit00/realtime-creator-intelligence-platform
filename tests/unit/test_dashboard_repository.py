from datetime import UTC, datetime, timedelta, timezone
from unittest.mock import MagicMock

import pytest

from src.dashboard.repository import (
    ANOMALY_PROJECTION,
    AUDIENCE_PROJECTION,
    CHAT_PROJECTION,
    HEALTH_PROJECTION,
    INSIGHT_PROJECTION,
    MAX_QUERY_ROWS,
    QUERY_TIMEOUT_MS,
    DashboardQueryError,
    DashboardRepository,
    DashboardScope,
    build_health_filter,
    build_intelligence_pipeline,
    build_window_filter,
    enforce_row_limit,
)
from src.insights.detector import DETECTOR_VERSIONS
from src.insights.schema import WORK_ITEMS_COLLECTION

START = datetime(2026, 12, 16, 12, tzinfo=UTC)
END = START + timedelta(hours=2)

SCOPE = DashboardScope(
    channel_id="123456",
    start=START,
    end=END,
)


def test_twitch_window_filter() -> None:
    query = build_window_filter(SCOPE)

    assert query == {
        "source": "twitch",
        "channel_id": "123456",
        "window_start": {
            "$gte": START,
            "$lt": END,
        },
        "window_end": {
            "$lte": END,
        },
    }


def test_scope_timezone_normalization() -> None:
    local = timezone(timedelta(hours=1))

    scope = DashboardScope(
        channel_id="123456",
        start=START.astimezone(local),
        end=END.astimezone(local),
    )

    assert scope.start == START
    assert scope.end == END
    assert scope.start.tzinfo == UTC


@pytest.mark.parametrize(
    ("channel_id", "start", "end"),
    [
        ("invalid", START, END),
        ("123456", START, START),
        ("123456", END, START),
        ("123456", START, START + timedelta(days=8)),
        ("123456", START.replace(tzinfo=None), END),
        ("123456", START + timedelta(seconds=1), END),
    ],
)
def test_invalid_scope(
    channel_id: str,
    start: datetime,
    end: datetime,
) -> None:
    with pytest.raises(ValueError):
        DashboardScope(channel_id, start, end)


def test_health_filter_includes_global_gaps() -> None:
    query = build_health_filter(SCOPE)

    assert query["source"] == "twitch"

    assert query["channel_id"] == {
        "$in": ["123456", None],
    }

    assert query["gap_start"] == {
        "$lt": END,
    }

    assert query["$or"] == [
        {"gap_end": None},
        {
            "gap_end": {
                "$gt": START,
            },
        },
    ]


def test_projections_exclude_identifiers() -> None:
    sensitive = {
        "channel_id",
        "stream_id",
        "event_id",
        "source_session_id",
        "gap_id",
        "anomaly_id",
        "group_id",
        "insight_id",
        "user_id",
        "user_login",
        "text",
    }

    for projection in (
        CHAT_PROJECTION,
        AUDIENCE_PROJECTION,
        HEALTH_PROJECTION,
        ANOMALY_PROJECTION,
        INSIGHT_PROJECTION,
    ):
        assert projection["_id"] == 0
        assert not sensitive.intersection(projection)


def test_intelligence_pipeline_includes_episode_continuations() -> None:
    pipeline = build_intelligence_pipeline(SCOPE)

    match = pipeline[0]["$match"]

    assert match["source"] == "twitch"
    assert match["detector_version"] == {"$in": list(DETECTOR_VERSIONS)}

    assert match["$or"] == [
        {
            "status": {
                "$in": [
                    "PENDING",
                    "COMPLETED",
                    "FAILED",
                ],
            },
        },
        {
            "status": "SUPPRESSED",
            "last_error": "EPISODE_CONTINUATION",
        },
    ]

    assert match["anomaly_ids.0"]["$exists"] is True


def test_insights_require_completed_jobs() -> None:
    pipeline = build_intelligence_pipeline(SCOPE)

    condition = pipeline[-1]["$project"]["insight"]["$cond"]

    assert condition[0] == {
        "$eq": ["$status", "COMPLETED"],
    }

    assert condition[2] is None


def test_query_row_limit() -> None:
    records = [{}] * MAX_QUERY_ROWS

    assert enforce_row_limit(records) == records

    with pytest.raises(DashboardQueryError):
        enforce_row_limit(records + [{}])


def test_repository_intelligence_query() -> None:
    database = MagicMock()

    collection = database[WORK_ITEMS_COLLECTION]
    collection.aggregate.return_value = []

    repository = DashboardRepository(database)

    assert repository.load_intelligence(SCOPE) == []

    collection.aggregate.assert_called_once_with(
        build_intelligence_pipeline(SCOPE),
        maxTimeMS=QUERY_TIMEOUT_MS,
    )
