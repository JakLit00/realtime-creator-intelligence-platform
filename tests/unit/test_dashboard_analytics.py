from datetime import UTC, datetime, timedelta

import pytest

from src.dashboard.analytics import (
    calculate_audience_kpis,
    calculate_chat_kpis,
    calculate_intelligence_kpis,
    calculate_quality_kpis,
    merge_intervals,
    safe_ratio,
)
from src.dashboard.repository import DashboardScope
from src.serving.schema import (
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

START = datetime(2026, 12, 16, 12, tzinfo=UTC)

SCOPE = DashboardScope(
    channel_id="123456",
    start=START,
    end=START + timedelta(hours=2),
)


def test_weighted_classification_coverage() -> None:
    first = {
        **dict.fromkeys(INTENT_COUNT_FIELDS, 0),
        **dict.fromkeys(TECHNICAL_COUNT_FIELDS, 0),
        "message_count": 100,
        "classified_count": 80,
        "question_count": 40,
        "technical_issue_count": 10,
        "positive_feedback_count": 30,
        "unclassified_count": 20,
        "technical_audio_count": 4,
        "technical_video_count": 2,
        "technical_connection_count": 1,
        "technical_other_count": 1,
        "technical_topic_unclassified_count": 2,
        "window_end": START + timedelta(minutes=1),
    }

    second = {
        **dict.fromkeys(INTENT_COUNT_FIELDS, 0),
        **dict.fromkeys(TECHNICAL_COUNT_FIELDS, 0),
        "message_count": 20,
        "classified_count": 20,
        "question_count": 20,
        "window_end": START + timedelta(minutes=2),
    }

    result = calculate_chat_kpis(
        [first, second],
    )

    assert result.message_count == 120
    assert result.classified_count == 100

    assert result.classification_coverage == pytest.approx(
        100 / 120,
    )

    assert result.messages_per_observed_minute == 60

    assert result.intent_counts["question_count"] == 60

    assert result.intent_shares["question_count"] == 0.5

    assert result.technical_shares["technical_audio_count"] == 0.4

    assert sum(result.intent_shares.values()) == pytest.approx(1.0)

    assert sum(result.technical_shares.values()) == pytest.approx(1.0)

    assert result.latest_window_end == second["window_end"]


def test_empty_chat_metrics() -> None:
    result = calculate_chat_kpis([])

    assert result.observed_windows == 0
    assert result.message_count is None
    assert result.classified_count is None
    assert result.classification_coverage is None
    assert result.messages_per_observed_minute is None

    assert all(value is None for value in result.intent_shares.values())

    assert all(value is None for value in result.technical_shares.values())


def test_weighted_audience_average() -> None:
    rows = [
        {
            "status": "ONLINE",
            "snapshot_count": 1,
            "viewer_sample_count": 1,
            "viewer_avg": 100.0,
            "viewer_max": 100,
            "viewer_latest": 100,
            "last_observed_at": START,
        },
        {
            "status": "ONLINE",
            "snapshot_count": 3,
            "viewer_sample_count": 3,
            "viewer_avg": 200.0,
            "viewer_max": 220,
            "viewer_latest": 210,
            "last_observed_at": START + timedelta(minutes=1),
        },
    ]

    result = calculate_audience_kpis(rows)

    assert result.viewer_sample_count == 4
    assert result.snapshot_count == 4
    assert result.average_viewers == 175
    assert result.peak_viewers == 220
    assert result.latest_viewers == 210


def test_offline_snapshot_is_not_zero_viewers() -> None:
    rows = [
        {
            "status": "ONLINE",
            "snapshot_count": 1,
            "viewer_sample_count": 1,
            "viewer_avg": 100.0,
            "viewer_max": 100,
            "viewer_latest": 100,
            "last_observed_at": START,
        },
        {
            "status": "OFFLINE",
            "snapshot_count": 1,
            "viewer_sample_count": 0,
            "viewer_avg": None,
            "viewer_max": None,
            "viewer_latest": None,
            "last_observed_at": START + timedelta(minutes=1),
        },
    ]

    result = calculate_audience_kpis(rows)

    assert result.average_viewers == 100
    assert result.peak_viewers == 100
    assert result.latest_viewers is None
    assert result.latest_status == "OFFLINE"
    assert result.offline_windows == 1


def test_empty_audience_metrics() -> None:
    result = calculate_audience_kpis([])

    assert result.viewer_sample_count == 0
    assert result.average_viewers is None
    assert result.peak_viewers is None
    assert result.latest_viewers is None
    assert result.latest_status is None


def test_overlapping_intervals() -> None:
    intervals = [
        (
            START,
            START + timedelta(minutes=10),
        ),
        (
            START + timedelta(minutes=5),
            START + timedelta(minutes=15),
        ),
        (
            START + timedelta(minutes=15),
            START + timedelta(minutes=20),
        ),
    ]

    assert merge_intervals(intervals) == [
        (
            START,
            START + timedelta(minutes=20),
        )
    ]


def test_gap_duration_clipping_and_deduplication() -> None:
    gaps = [
        {
            "transport": "EVENTSUB",
            "gap_start": START - timedelta(minutes=5),
            "gap_end": START + timedelta(minutes=10),
        },
        {
            "transport": "HELIX",
            "gap_start": START + timedelta(minutes=5),
            "gap_end": START + timedelta(minutes=20),
        },
        {
            "transport": "EVENTSUB",
            "gap_start": START + timedelta(minutes=15),
            "gap_end": None,
        },
    ]

    result = calculate_quality_kpis(
        gaps,
        SCOPE,
        now=START + timedelta(minutes=25),
    )

    assert result.recorded_gaps == 3
    assert result.open_gaps == 1

    assert result.affected_seconds == 25 * 60

    assert result.affected_seconds_by_transport == {
        "EVENTSUB": 20 * 60,
        "HELIX": 15 * 60,
    }


def test_intelligence_kpis() -> None:
    groups = [
        {
            "status": "COMPLETED",
            "anomalies": [{}, {}],
            "insight": {"summary": "Above baseline."},
        },
        {
            "status": "PENDING",
            "anomalies": [{}],
            "insight": None,
        },
        {
            "status": "FAILED",
            "anomalies": [{}, {}],
            "insight": None,
        },
        {
            "status": "COMPLETED",
            "anomalies": [{}],
            "insight": None,
        },
    ]

    result = calculate_intelligence_kpis(groups)

    assert result.anomaly_groups == 4
    assert result.anomalies == 6
    assert result.completed_insights == 1
    assert result.pending_insights == 1
    assert result.failed_insights == 1
    assert result.missing_completed_insights == 1


def test_safe_ratio() -> None:
    assert safe_ratio(0, 100) == 0
    assert safe_ratio(10, 100) == 0.1
    assert safe_ratio(0, 0) is None
