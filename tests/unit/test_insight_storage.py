from datetime import UTC, datetime, timedelta

from src.insights.detector import (
    Observation,
    detect_anomaly,
)
from src.insights.features import WindowEvaluation
from src.insights.storage import (
    build_anomaly_documents,
    build_group_identity,
)

NOW = datetime(2026, 12, 16, 12, 30, tzinfo=UTC)


def current_window():
    return {
        "source": "synthetic",
        "channel_id": "test-channel",
        "window_start": NOW,
        "window_end": NOW + timedelta(minutes=1),
    }


def anomaly_evaluation():
    volume_history = [
        Observation(
            NOW - timedelta(minutes=index),
            100,
        )
        for index in range(1, 21)
    ]

    share_history = [
        Observation(
            NOW - timedelta(minutes=index),
            0.1,
            sample_size=100,
        )
        for index in range(1, 21)
    ]

    return WindowEvaluation(
        status="EVALUATED",
        results={
            "message_count": detect_anomaly(
                "message_count",
                Observation(NOW, 200),
                volume_history,
            ),
            "question_share": detect_anomaly(
                "question_share",
                Observation(NOW, 0.4, sample_size=200),
                share_history,
            ),
        },
    )


def test_deterministic_anomaly_identity():
    evaluation = anomaly_evaluation()

    first = build_anomaly_documents(
        "chat",
        current_window(),
        evaluation,
        detected_at=NOW,
    )

    second = build_anomaly_documents(
        "chat",
        current_window(),
        evaluation,
        detected_at=NOW + timedelta(minutes=5),
    )

    assert len(first) == 2

    assert [document["anomaly_id"] for document in first] == [
        document["anomaly_id"] for document in second
    ]


def test_anomaly_grouping():
    documents = build_anomaly_documents(
        "chat",
        current_window(),
        anomaly_evaluation(),
    )

    assert len(documents) == 2

    assert len({document["group_id"] for document in documents}) == 1

    assert len({document["anomaly_id"] for document in documents}) == 2


def test_source_gap_creates_no_documents():
    documents = build_anomaly_documents(
        "chat",
        current_window(),
        WindowEvaluation(status="GAP_OVERLAP"),
    )

    assert documents == []


def test_source_isolation():
    first = current_window()

    second = {
        **first,
        "source": "twitch",
    }

    assert (
        build_group_identity("chat", first)["group_id"]
        != build_group_identity("chat", second)["group_id"]
    )


def test_stream_identity_isolation():
    first = {
        **current_window(),
        "stream_id": "stream-a",
    }

    second = {
        **first,
        "stream_id": "stream-b",
    }

    assert (
        build_group_identity("audience", first)["group_id"]
        != build_group_identity("audience", second)["group_id"]
    )
