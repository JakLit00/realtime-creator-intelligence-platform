from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from src.insights.detector import DETECTOR_VERSION, DETECTOR_VERSIONS
from src.insights.schema import WORK_ITEMS_COLLECTION
from src.insights.signals import highlight_ratio
from src.insights.work_items import (
    WorkItemStore,
    anomaly_documents_match,
    build_unprocessed_pipeline,
)


def test_chat_lookup():
    pipeline = build_unprocessed_pipeline(
        "chat",
        "twitch",
    )

    lookup = pipeline[1]["$lookup"]
    job_filter = lookup["pipeline"][0]["$match"]

    assert lookup["from"] == WORK_ITEMS_COLLECTION
    assert job_filter["source"] == "twitch"
    assert job_filter["detector_version"] == {"$in": list(DETECTOR_VERSIONS)}
    assert job_filter["window_kind"] == "chat"
    assert job_filter["stream_id"] is None


def test_audience_stream_isolation():
    pipeline = build_unprocessed_pipeline(
        "audience",
        "twitch",
    )

    lookup = pipeline[1]["$lookup"]
    job_filter = lookup["pipeline"][0]["$match"]

    assert lookup["let"]["stream_id"] == "$stream_id"

    assert {
        "$eq": ["$stream_id", "$$stream_id"],
    } in job_filter["$expr"]["$and"]


def test_channel_filter():
    pipeline = build_unprocessed_pipeline(
        "chat",
        "synthetic",
        channel_id="test-channel",
    )

    assert pipeline[0]["$match"] == {
        "source": "synthetic",
        "channel_id": "test-channel",
    }


def test_batch_limit():
    pipeline = build_unprocessed_pipeline(
        "chat",
        "twitch",
        limit=50,
    )

    assert {"$limit": 50} in pipeline


@pytest.mark.parametrize("limit", [0, -1, 1001])
def test_invalid_batch_limit(limit: int):
    with pytest.raises(ValueError):
        build_unprocessed_pipeline(
            "chat",
            "twitch",
            limit=limit,
        )


def test_invalid_source():
    with pytest.raises(ValueError):
        build_unprocessed_pipeline(
            "chat",
            "invalid",
        )


def test_already_processed_windows_excluded():
    pipeline = build_unprocessed_pipeline(
        "chat",
        "twitch",
    )

    assert {
        "$match": {
            "_existing_work.0": {
                "$exists": False,
            },
        },
    } in pipeline


def test_anomaly_comparison_ignores_storage_metadata():
    expected = [
        {
            "anomaly_id": "anomaly-a",
            "direction": "INCREASE",
            "observed_value": 200.0,
        },
    ]

    persisted = [
        {
            **expected[0],
            "_id": "storage-id",
            "detected_at": datetime.now(UTC),
        },
    ]

    assert anomaly_documents_match(expected, persisted)


def test_changed_anomaly_rejected():
    expected = [
        {
            "anomaly_id": "anomaly-a",
            "direction": "INCREASE",
        },
    ]

    persisted = [
        {
            "anomaly_id": "anomaly-a",
            "direction": "DECREASE",
        },
    ]

    assert not anomaly_documents_match(expected, persisted)


def test_missing_anomaly_rejected():
    expected = [
        {
            "anomaly_id": "anomaly-a",
        },
    ]

    assert not anomaly_documents_match(expected, [])


def test_empty_anomaly_groups_match():
    assert anomaly_documents_match([], [])


def test_episode_continuation():
    database = MagicMock()
    store = WorkItemStore(database)

    identity = {
        "source": "twitch",
        "channel_id": "test-channel",
        "stream_id": "test-stream",
        "window_kind": "audience",
        "detector_version": DETECTOR_VERSION,
        "window_start": datetime(2026, 12, 17, 12, 30, tzinfo=UTC),
    }

    anomaly = {
        "metric": "viewer_avg",
        "direction": "DECREASE",
    }

    store._collection.find_one.return_value = {
        "group_id": "previous-group",
    }

    store._anomalies.load_group = MagicMock(return_value=[anomaly])

    assert store._is_episode_continuation(identity, [anomaly])

    assert not store._is_episode_continuation(
        identity,
        [{**anomaly, "direction": "INCREASE"}],
    )

    initial = {**anomaly, "baseline_value": 1950.0, "observed_value": 1249.0}
    severe = {**initial, "observed_value": 619.0}
    store._anomalies.load_group.return_value = [initial]
    assert not store._is_episode_continuation(identity, [severe])
    store._anomalies.load_group.return_value = [severe]
    assert store._is_episode_continuation(identity, [severe])

    store._collection.find_one.return_value = None

    assert not store._is_episode_continuation(identity, [anomaly])


def test_highlight_signal():
    evidence = [
        {
            "metric": "message_count",
            "direction": "INCREASE",
            "observed_value": 274.0,
            "baseline_value": 43.5,
        },
        {
            "metric": "reaction_share",
            "direction": "INCREASE",
            "observed_value": 0.77,
            "baseline_value": 0.485,
        },
    ]
    assert highlight_ratio(evidence) == pytest.approx(274 / 43.5)
    assert highlight_ratio(evidence[:1]) is None
