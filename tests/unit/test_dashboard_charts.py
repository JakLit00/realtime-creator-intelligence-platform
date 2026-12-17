from datetime import UTC, datetime, timedelta

import pandas as pd
import pytest

from src.dashboard.charts import (
    CHAT_METRIC_FIELDS,
    COLORS,
    build_audience_frame,
    build_chat_frame,
    minute_index,
    time_series_chart,
)
from src.dashboard.repository import DashboardScope

START = datetime(2026, 12, 16, 12, tzinfo=UTC)

SCOPE = DashboardScope(
    channel_id="123456",
    start=START,
    end=START + timedelta(minutes=3),
)


def test_minute_index_uses_half_open_range() -> None:
    index = minute_index(SCOPE)

    assert len(index) == 3
    assert index[0] == START
    assert index[-1] == START + timedelta(minutes=2)


def test_chat_missing_minute_is_not_zero() -> None:
    row = {
        **dict.fromkeys(CHAT_METRIC_FIELDS, 0),
        "window_start": START,
        "message_count": 100,
        "classified_count": 80,
    }

    frame = build_chat_frame(
        [row],
        SCOPE,
    )

    assert frame.iloc[0]["message_count"] == 100

    assert frame.iloc[0]["classification_coverage"] == pytest.approx(0.8)

    assert pd.isna(
        frame.iloc[1]["message_count"],
    )

    assert pd.isna(
        frame.iloc[2]["classification_coverage"],
    )


def test_empty_chat_frame() -> None:
    frame = build_chat_frame(
        [],
        SCOPE,
    )

    assert len(frame) == 3

    assert frame["message_count"].isna().all()

    assert frame["classification_coverage"].isna().all()


def test_audience_minute_weighting() -> None:
    rows = [
        {
            "window_start": START,
            "status": "ONLINE",
            "viewer_sample_count": 1,
            "viewer_avg": 100,
            "viewer_max": 100,
        },
        {
            "window_start": START,
            "status": "ONLINE",
            "viewer_sample_count": 3,
            "viewer_avg": 200,
            "viewer_max": 220,
        },
        {
            "window_start": START + timedelta(minutes=1),
            "status": "OFFLINE",
            "viewer_sample_count": 0,
            "viewer_avg": None,
            "viewer_max": None,
        },
    ]

    frame = build_audience_frame(
        rows,
        SCOPE,
    )

    assert frame.iloc[0]["average_viewers"] == 175

    assert frame.iloc[0]["peak_viewers"] == 220

    assert frame.iloc[0]["viewer_samples"] == 4

    assert pd.isna(
        frame.iloc[1]["average_viewers"],
    )

    assert pd.isna(
        frame.iloc[2]["peak_viewers"],
    )


def test_empty_audience_frame() -> None:
    frame = build_audience_frame(
        [],
        SCOPE,
    )

    assert len(frame) == 3

    assert frame["average_viewers"].isna().all()


def test_chart_preserves_missing_data() -> None:
    frame = build_chat_frame(
        [],
        SCOPE,
    )

    figure = time_series_chart(
        frame,
        [
            (
                "message_count",
                "Messages",
                COLORS["teal"],
            ),
        ],
        y_title="Messages per minute",
    )

    assert len(figure.data) == 1

    assert figure.data[0].connectgaps is False
