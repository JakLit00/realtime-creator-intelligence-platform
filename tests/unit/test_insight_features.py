from datetime import UTC, datetime, timedelta

from src.insights.context import build_recent_context
from src.insights.features import (
    audience_features,
    chat_features,
    evaluate_window,
    overlaps_source_gap,
)
from src.serving.schema import (
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

NOW = datetime(2026, 12, 16, 12, 30, tzinfo=UTC)


def chat_document(
    start=NOW,
    *,
    channel="channel-a",
    multiplier=1,
):
    return {
        "source": "synthetic",
        "channel_id": channel,
        "window_start": start,
        "window_end": start + timedelta(minutes=1),
        "message_count": 100 * multiplier,
        **dict.fromkeys(INTENT_COUNT_FIELDS, 0),
        **dict.fromkeys(TECHNICAL_COUNT_FIELDS, 0),
        "question_count": 20 * multiplier,
        "positive_feedback_count": 30 * multiplier,
        "reaction_count": 40 * multiplier,
        "unclassified_count": 10 * multiplier,
    }


def audience_document(
    start=NOW,
    *,
    stream="stream-a",
    viewers=1000,
    status="ONLINE",
):
    return {
        "source": "synthetic",
        "channel_id": "channel-a",
        "stream_id": stream,
        "status": status,
        "window_start": start,
        "window_end": start + timedelta(minutes=1),
        "viewer_avg": viewers,
        "viewer_sample_count": 2,
    }


def source_gap(
    start=NOW,
    end=NOW + timedelta(minutes=1),
    *,
    transport="EVENTSUB",
    channel=None,
):
    return {
        "source": "synthetic",
        "channel_id": channel,
        "stream_id": None,
        "transport": transport,
        "gap_start": start,
        "gap_end": end,
    }


def chat_history():
    return [
        chat_document(
            NOW - timedelta(minutes=index),
        )
        for index in range(1, 21)
    ]


def test_chat_feature_extraction():
    features = chat_features(chat_document())

    assert features["message_count"].value == 100
    assert features["question_share"].value == 0.20
    assert features["reaction_share"].value == 0.40
    assert features["unclassified_share"].value == 0.10
    assert features["technical_audio_share"].value == 0


def test_audience_feature_extraction():
    features = audience_features(audience_document())

    assert features["viewer_avg"].value == 1000


def test_offline_audience_excluded():
    result = evaluate_window(
        "audience",
        audience_document(status="OFFLINE"),
        [],
        [],
    )

    assert result.status == "OFFLINE"
    assert not result.results


def test_volume_spike_detection():
    result = evaluate_window(
        "chat",
        chat_document(multiplier=2),
        chat_history(),
        [],
    )

    assert result.status == "EVALUATED"
    assert result.results["message_count"].status == "ANOMALY"
    assert result.results["question_share"].status == "NORMAL"


def test_current_gap_suppresses_detection():
    result = evaluate_window(
        "chat",
        chat_document(multiplier=5),
        chat_history(),
        [source_gap()],
    )

    assert result.status == "GAP_OVERLAP"
    assert not result.results


def test_open_gap_suppresses_detection():
    gap = source_gap(
        NOW - timedelta(minutes=10),
        None,
    )

    assert overlaps_source_gap(
        "chat",
        chat_document(),
        gap,
    )


def test_irrelevant_transport():
    gap = source_gap(transport="HELIX")

    assert not overlaps_source_gap(
        "chat",
        chat_document(),
        gap,
    )


def test_irrelevant_channel():
    gap = source_gap(channel="channel-b")

    assert not overlaps_source_gap(
        "chat",
        chat_document(),
        gap,
    )


def test_gap_boundary():
    gap = source_gap(
        NOW - timedelta(minutes=1),
        NOW,
    )

    assert not overlaps_source_gap(
        "chat",
        chat_document(),
        gap,
    )


def test_zero_duration_gap():
    gap = source_gap(
        NOW + timedelta(seconds=10),
        NOW + timedelta(seconds=10),
    )

    assert not overlaps_source_gap(
        "chat",
        chat_document(),
        gap,
    )


def test_historical_gap_exclusion():
    gap = source_gap(
        NOW - timedelta(minutes=10),
        NOW - timedelta(minutes=5),
    )

    result = evaluate_window(
        "chat",
        chat_document(),
        chat_history(),
        [gap],
    )

    assert result.results["message_count"].baseline_size == 15


def test_channel_isolation():
    observations = [
        chat_document(
            NOW - timedelta(minutes=index),
            channel="channel-b",
        )
        for index in range(1, 21)
    ]

    result = evaluate_window(
        "chat",
        chat_document(),
        observations,
        [],
    )

    assert result.results["message_count"].status == "INSUFFICIENT_HISTORY"


def test_audience_stream_isolation():
    observations = [
        audience_document(
            NOW - timedelta(minutes=index),
            stream="previous-stream",
        )
        for index in range(1, 21)
    ]

    result = evaluate_window(
        "audience",
        audience_document(),
        observations,
        [],
    )

    assert result.results["viewer_avg"].status == "INSUFFICIENT_HISTORY"


def test_audience_drop():
    observations = [
        audience_document(
            NOW - timedelta(minutes=index),
        )
        for index in range(1, 21)
    ]

    result = evaluate_window(
        "audience",
        audience_document(viewers=600),
        observations,
        [],
    )

    assert result.results["viewer_avg"].status == "ANOMALY"

    anomaly = result.results["viewer_avg"].anomaly

    assert anomaly is not None
    assert anomaly.direction == "DECREASE"


def test_recent_context_weighted_aggregation():
    first = chat_document(multiplier=1)
    second = chat_document(
        NOW - timedelta(minutes=1),
        multiplier=3,
    )

    second["question_count"] = 0

    identity = {
        **first,
        "window_kind": "chat",
    }

    result = build_recent_context(
        identity,
        [first, second],
        [
            audience_document(viewers=1000),
            audience_document(
                NOW - timedelta(minutes=1),
                viewers=1200,
            ),
        ],
        [],
    )

    assert result["chat"]["available_windows"] == 2
    assert result["chat"]["message_count"] == 400
    assert result["chat"]["shares"]["question_share"] == 0.05

    assert result["audience"]["viewer_avg"] == 1100.0
    assert result["audience"]["viewer_change"] == -200.0
    assert result["audience"]["viewer_tail"] == [1200.0, 1000.0]
    assert result["chat"]["technical_counts"]["technical_audio_share"] == 0


def test_repeated_video_reports():
    current = chat_document()
    current["technical_issue_count"] = 4
    current["technical_video_count"] = 4

    observations = chat_history()
    observations[0]["technical_issue_count"] = 1
    observations[0]["technical_video_count"] = 1

    legacy = evaluate_window(
        "chat",
        current,
        observations,
        [],
        detector_version="robust-mad-v2",
    )

    enhanced = evaluate_window(
        "chat",
        current,
        observations,
        [],
    )

    assert legacy.results["technical_video_share"].status == "NORMAL"
    assert enhanced.results["technical_video_share"].status == "ANOMALY"
