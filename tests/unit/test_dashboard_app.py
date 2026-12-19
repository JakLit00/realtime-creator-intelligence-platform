from datetime import timedelta
from pathlib import Path
from unittest.mock import MagicMock, patch

import pytest
import streamlit as st
from streamlit.testing.v1 import AppTest

from src.dashboard.config import Creator
from src.dashboard.recommendations import RecommendationHistory
from src.dashboard.repository import DashboardData, DashboardScope
from src.dashboard.views import insight_status
from src.insights.llm import ACTIONS, NO_ACTION, PROMPT_VERSION
from src.serving.schema import (
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

APP_PATH = Path(__file__).resolve().parents[2] / "src" / "dashboard" / "app.py"

CREATORS = (
    Creator(
        alias="Creator 01",
        channel_id="111",
    ),
    Creator(
        alias="Creator 02",
        channel_id="222",
    ),
)

PAGES = (
    "Overview",
    "Audience Analytics",
    "Chat Intelligence",
    "Stream Lifecycle",
    "AI Insights",
    "Data Quality",
)


@pytest.fixture(autouse=True)
def clear_streamlit_cache():
    st.cache_data.clear()
    st.cache_resource.clear()

    yield

    st.cache_data.clear()
    st.cache_resource.clear()


def make_empty_dataset(
    scope: DashboardScope,
) -> DashboardData:
    return DashboardData(
        chat=[],
        audience=[],
        gaps=[],
        intelligence=[],
    )


def make_test_dataset(
    scope: DashboardScope,
) -> DashboardData:
    start = scope.end - timedelta(minutes=2)
    end = start + timedelta(minutes=1)

    chat = {
        **dict.fromkeys(INTENT_COUNT_FIELDS, 0),
        **dict.fromkeys(TECHNICAL_COUNT_FIELDS, 0),
        "window_start": start,
        "window_end": end,
        "message_count": 100,
        "classified_count": 80,
        "classification_coverage": 0.8,
        "question_count": 40,
        "technical_issue_count": 10,
        "positive_feedback_count": 30,
        "unclassified_count": 20,
        "technical_audio_count": 10,
    }

    audience = {
        "window_start": start,
        "window_end": end,
        "status": "ONLINE",
        "snapshot_count": 4,
        "viewer_sample_count": 4,
        "viewer_avg": 120.0,
        "viewer_min": 110,
        "viewer_max": 130,
        "viewer_latest": 125,
        "first_observed_at": start,
        "last_observed_at": end - timedelta(seconds=1),
    }

    gap = {
        "transport": "EVENTSUB",
        "status": "GAP_CLOSED",
        "reason": "CONNECTION_LOST",
        "gap_start": start,
        "gap_end": start + timedelta(seconds=30),
    }

    intelligence = {
        "window_start": start,
        "window_end": end,
        "window_kind": "chat",
        "status": "COMPLETED",
        "anomalies": [
            {
                "metric": "question_share",
                "direction": "INCREASE",
                "observed_value": 0.4,
                "baseline_value": 0.2,
                "score": 2.2,
            }
        ],
        "insight": {
            "summary": "Above baseline: question share.",
            "suggested_action": "Review recent stream events.",
            "model": "qwen3:8b-q4_K_M",
            "prompt_version": "insight-v4",
            "generated_at": end,
        },
    }

    return DashboardData(
        chat=[chat],
        audience=[audience],
        gaps=[gap],
        intelligence=[intelligence],
    )


@pytest.mark.parametrize(
    "dataset_factory",
    [
        make_empty_dataset,
        make_test_dataset,
    ],
)
def test_all_dashboard_views(
    dataset_factory,
) -> None:
    with (
        patch(
            "src.dashboard.config.load_creators",
            return_value=CREATORS,
        ),
        patch(
            "src.dashboard.database.create_reader_client",
            return_value=MagicMock(),
        ),
        patch(
            "src.dashboard.repository.DashboardRepository.load",
            autospec=True,
            side_effect=lambda repository, scope: dataset_factory(
                scope,
            ),
        ),
    ):
        app = AppTest.from_file(
            str(APP_PATH),
            default_timeout=30,
        )

        app.run()

        assert not app.exception
        assert not app.error

        for page in PAGES:
            app.sidebar.radio[0].set_value(page).run()

            assert not app.exception, page
            assert not app.error, page

            assert app.title[0].value == page


def test_overview_displays_correct_kpis() -> None:
    with (
        patch(
            "src.dashboard.config.load_creators",
            return_value=CREATORS,
        ),
        patch(
            "src.dashboard.database.create_reader_client",
            return_value=MagicMock(),
        ),
        patch(
            "src.dashboard.repository.DashboardRepository.load",
            autospec=True,
            side_effect=lambda repository, scope: make_test_dataset(
                scope,
            ),
        ),
    ):
        app = AppTest.from_file(
            str(APP_PATH),
            default_timeout=30,
        )

        app.run()

        assert not app.exception

        metrics = {metric.label: metric.value for metric in app.metric}

        assert metrics["Total messages"] == "100"
        assert metrics["Average viewers"] == "120"
        assert metrics["Peak viewers"] == "130"
        assert metrics["Classification coverage"] == "80.0%"
        assert metrics["Completed AI insights"] == "1"


def test_creator_and_time_filtering() -> None:
    with (
        patch(
            "src.dashboard.config.load_creators",
            return_value=CREATORS,
        ),
        patch(
            "src.dashboard.database.create_reader_client",
            return_value=MagicMock(),
        ),
        patch(
            "src.dashboard.repository.DashboardRepository.load",
            autospec=True,
            side_effect=lambda repository, scope: make_empty_dataset(
                scope,
            ),
        ) as loader,
    ):
        app = AppTest.from_file(
            str(APP_PATH),
            default_timeout=30,
        )

        app.run()

        assert not app.exception

        app.sidebar.selectbox[0].set_value(
            "Creator 02",
        ).run()

        assert not app.exception

        selected_scope = loader.call_args.args[1]

        assert selected_scope.channel_id == "222"

        app.sidebar.selectbox[1].set_value(
            "Last 6 hours",
        ).run()

        assert not app.exception

        selected_scope = loader.call_args.args[1]

        assert selected_scope.end - selected_scope.start == timedelta(
            hours=6,
        )


def test_database_failure_is_handled() -> None:
    with (
        patch(
            "src.dashboard.config.load_creators",
            return_value=CREATORS,
        ),
        patch(
            "src.dashboard.database.create_reader_client",
            side_effect=RuntimeError(
                "Controlled database failure.",
            ),
        ),
    ):
        app = AppTest.from_file(
            str(APP_PATH),
            default_timeout=30,
        )

        app.run()

        assert not app.exception
        assert len(app.error) == 1

        assert "Dashboard data is currently unavailable" in (app.error[0].value)


def make_lifecycle_dataset(
    scope: DashboardScope,
) -> DashboardData:
    template = make_test_dataset(scope)

    start = scope.end - timedelta(minutes=12)

    chat = []
    audience = []

    for minute in range(8):
        window_start = start + timedelta(minutes=minute)
        window_end = window_start + timedelta(minutes=1)

        online = minute < 3

        messages = 100 if online else 10
        classified = 80 if online else 8

        chat.append(
            {
                **template.chat[0],
                **dict.fromkeys(INTENT_COUNT_FIELDS, 0),
                **dict.fromkeys(TECHNICAL_COUNT_FIELDS, 0),
                "window_start": window_start,
                "window_end": window_end,
                "message_count": messages,
                "classified_count": classified,
                "classification_coverage": 0.8,
                "other_count": classified,
                "unclassified_count": messages - classified,
                "farewell_count": 20 if online else 2,
                "farewell_evaluated_count": messages,
            }
        )

        audience.append(
            {
                **template.audience[0],
                "window_start": window_start,
                "window_end": window_end,
                "status": "ONLINE" if online else "OFFLINE",
                "snapshot_count": 2,
                "viewer_sample_count": 2 if online else 0,
                "viewer_avg": 120.0 if online else None,
                "viewer_min": 110 if online else None,
                "viewer_max": 130 if online else None,
                "viewer_latest": 125 if online else None,
                "first_observed_at": window_start,
                "last_observed_at": (window_start + timedelta(seconds=30)),
            }
        )

    return DashboardData(
        chat=chat,
        audience=audience,
        gaps=[],
        intelligence=[],
    )


def test_lifecycle_dashboard() -> None:
    with (
        patch(
            "src.dashboard.config.load_creators",
            return_value=CREATORS,
        ),
        patch(
            "src.dashboard.database.create_reader_client",
            return_value=MagicMock(),
        ),
        patch(
            "src.dashboard.repository.DashboardRepository.load",
            autospec=True,
            side_effect=lambda repository, scope: make_lifecycle_dataset(
                scope,
            ),
        ),
    ):
        app = AppTest.from_file(
            str(APP_PATH),
            default_timeout=30,
        )

        app.run()

        app.sidebar.radio[0].set_value(
            "Stream Lifecycle",
        ).run()

        assert not app.exception
        assert not app.error

        metrics = {metric.label: metric.value for metric in app.metric}

        assert metrics["Observed offline transitions"] == "1"
        assert metrics["Likely planned ends"] == "1"
        assert metrics["Likely unexpected interruptions"] == "0"
        assert metrics["Unknown"] == "0"

        assert len(app.dataframe) == 2


def test_dashboard_waits_for_first_creator() -> None:
    with (
        patch(
            "src.dashboard.config.load_creators",
            return_value=(),
        ),
        patch(
            "src.dashboard.database.create_reader_client",
        ) as client_factory,
    ):
        app = AppTest.from_file(
            str(APP_PATH),
            default_timeout=30,
        )

        app.run()

        assert not app.exception
        assert not app.error

        assert any("Waiting for the first monitored creator" in item.value for item in app.info)

        client_factory.assert_not_called()


def test_dashboard_creator_registry_growth() -> None:
    expanded = (
        *CREATORS,
        Creator(
            alias="Creator 03",
            channel_id="333",
        ),
    )

    with (
        patch(
            "src.dashboard.config.load_creators",
            return_value=CREATORS,
        ) as registry_loader,
        patch(
            "src.dashboard.database.create_reader_client",
            return_value=MagicMock(),
        ),
        patch(
            "src.dashboard.repository.DashboardRepository.load",
            autospec=True,
            side_effect=lambda repository, scope: make_empty_dataset(
                scope,
            ),
        ),
    ):
        app = AppTest.from_file(
            str(APP_PATH),
            default_timeout=30,
        )

        app.run()

        assert not app.exception

        app.sidebar.selectbox[0].set_value(
            "Creator 02",
        ).run()

        registry_loader.return_value = expanded

        app.run()

        assert not app.exception

        assert app.sidebar.selectbox[0].options == [
            "Creator 01",
            "Creator 02",
            "Creator 03",
        ]

        assert app.sidebar.selectbox[0].value == "Creator 02"


def test_ai_insight_status():
    group = {
        "status": "COMPLETED",
        "insight": {
            "prompt_version": PROMPT_VERSION,
            "suggested_action": NO_ACTION,
        },
    }

    assert insight_status(group) == "Monitor only"

    group["insight"]["suggested_action"] = (
        "Check microphone levels and audio output, then monitor audio reports."
    )

    assert insight_status(group) == "Action recommended"

    group["insight"]["prompt_version"] = "insight-v5"

    assert insight_status(group) == "Historical insight"

    group["status"] = "SUPPRESSED"
    group["insight"] = None

    assert insight_status(group) == "Episode continuation"


def test_recommendation_history():
    from datetime import UTC, datetime

    start = datetime(2026, 12, 18, 12, tzinfo=UTC)
    scope = DashboardScope("111", start, start + timedelta(hours=1))
    sample = make_test_dataset(scope)
    group = sample.intelligence[0]
    group["window_start"] = start
    group["window_end"] = start + timedelta(minutes=1)
    group["insight"]["generated_at"] = start + timedelta(minutes=2, seconds=15)
    group["insight"]["suggested_action"] = ACTIONS["clarify_topic"]
    group["anomalies"][0]["baseline_value"] = 0.2
    group["anomalies"][0]["observed_value"] = 0.4

    rows = []
    audience = []
    for index in range(8):
        minute = start + timedelta(minutes=index)
        rows.append(
            {
                **sample.chat[0],
                "window_start": minute,
                "window_end": minute + timedelta(minutes=1),
                "question_count": 20,
            }
        )
        audience.append(
            {
                **sample.audience[0],
                "window_start": minute,
                "window_end": minute + timedelta(minutes=1),
                "stream_started_at": start,
            }
        )

    data = DashboardData(rows, audience, [], [group])
    history = RecommendationHistory(data)
    outcome = history.follow_up(group)
    assert outcome["status"] == "Near baseline"
    assert outcome["start"] == start + timedelta(minutes=3)

    later = {
        **group,
        "window_start": start + timedelta(minutes=1),
        "window_end": start + timedelta(minutes=2),
    }
    assert len(history.group_actions([group, later])) == 1

    gap = {
        "transport": "EVENTSUB",
        "gap_start": start + timedelta(minutes=4),
        "gap_end": start + timedelta(minutes=5),
    }
    interrupted = RecommendationHistory(DashboardData(rows, audience, [gap], [group]))
    assert "observed" not in interrupted.follow_up(group)
