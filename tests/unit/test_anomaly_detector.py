from datetime import UTC, datetime, timedelta

import pytest

from src.insights.detector import (
    METRIC_POLICIES,
    SHARE_POLICY,
    DetectionError,
    Observation,
    detect_anomaly,
)
from src.serving.schema import (
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

NOW = datetime(2026, 12, 16, 12, 30, tzinfo=UTC)


def history(
    values,
    sample_size=None,
):
    return [
        Observation(
            window_start=NOW - timedelta(minutes=index + 1),
            value=value,
            sample_size=sample_size,
        )
        for index, value in enumerate(values)
    ]


def test_stable_activity():
    result = detect_anomaly(
        "message_count",
        Observation(NOW, 100),
        history([100] * 20),
    )

    assert result.status == "NORMAL"
    assert result.anomaly is None
    assert result.baseline_size == 20


@pytest.mark.parametrize(
    ("value", "direction"),
    [
        (200, "INCREASE"),
        (30, "DECREASE"),
    ],
)
def test_activity_changes(value, direction):
    result = detect_anomaly(
        "message_count",
        Observation(NOW, value),
        history([100] * 20),
    )

    assert result.status == "ANOMALY"
    assert result.anomaly is not None
    assert result.anomaly.direction == direction
    assert result.anomaly.baseline_value == 100
    assert result.anomaly.score >= 1


def test_zero_mad_noise_protection():
    result = detect_anomaly(
        "message_count",
        Observation(NOW, 5),
        history([1] * 20),
    )

    assert result.status == "NORMAL"


def test_robust_baseline():
    result = detect_anomaly(
        "message_count",
        Observation(NOW, 200),
        history([100] * 19 + [1000]),
    )

    assert result.status == "ANOMALY"
    assert result.anomaly is not None
    assert result.anomaly.baseline_value == 100


def test_normal_variability():
    result = detect_anomaly(
        "message_count",
        Observation(NOW, 125),
        history([90, 100, 110] * 7),
    )

    assert result.status == "NORMAL"


def test_calibrated_activity_sensitivity():
    result = detect_anomaly(
        "message_count",
        Observation(NOW, 130),
        history([90, 100, 110] * 7),
    )

    assert result.status == "ANOMALY"
    assert result.anomaly is not None
    assert result.anomaly.direction == "INCREASE"


def test_cold_start():
    result = detect_anomaly(
        "message_count",
        Observation(NOW, 500),
        history([100] * 10),
    )

    assert result.status == "INSUFFICIENT_HISTORY"
    assert result.anomaly is None


def test_old_history_exclusion():
    observations = history([100] * 14)

    observations.extend(
        [
            Observation(
                NOW - timedelta(minutes=40 + index),
                100,
            )
            for index in range(10)
        ],
    )

    result = detect_anomaly(
        "message_count",
        Observation(NOW, 500),
        observations,
    )

    assert result.status == "INSUFFICIENT_HISTORY"
    assert result.baseline_size == 14


def test_future_data_exclusion():
    observations = history([100] * 20)

    observations.extend(
        [
            Observation(NOW, 1000),
            Observation(
                NOW + timedelta(minutes=1),
                1000,
            ),
        ],
    )

    result = detect_anomaly(
        "message_count",
        Observation(NOW, 250),
        observations,
    )

    assert result.status == "ANOMALY"
    assert result.anomaly is not None
    assert result.anomaly.baseline_value == 100
    assert result.baseline_size == 20


def test_duplicate_history_rejected():
    observations = history([100] * 20)

    observations.append(observations[0])

    with pytest.raises(DetectionError, match="Duplicate"):
        detect_anomaly(
            "message_count",
            Observation(NOW, 200),
            observations,
        )


@pytest.mark.parametrize(
    "field",
    [
        *INTENT_COUNT_FIELDS,
        *TECHNICAL_COUNT_FIELDS,
    ],
)
def test_equal_intent_policy(field):
    metric = field.removesuffix("_count") + "_share"

    assert METRIC_POLICIES[metric] == SHARE_POLICY

    result = detect_anomaly(
        metric,
        Observation(NOW, 0.30, sample_size=100),
        history([0.10] * 20, sample_size=100),
    )

    assert result.status == "ANOMALY"


def test_insufficient_share_sample():
    result = detect_anomaly(
        "technical_issue_share",
        Observation(NOW, 0.90, sample_size=10),
        history([0.05] * 20, sample_size=100),
    )

    assert result.status == "INSUFFICIENT_SAMPLE"


def test_insufficient_historical_sample():
    result = detect_anomaly(
        "question_share",
        Observation(NOW, 0.90, sample_size=100),
        history([0.05] * 20, sample_size=10),
    )

    assert result.status == "INSUFFICIENT_HISTORY"


def test_audience_drop():
    result = detect_anomaly(
        "viewer_avg",
        Observation(NOW, 600),
        history([1000] * 20),
    )

    assert result.status == "ANOMALY"
    assert result.anomaly is not None
    assert result.anomaly.direction == "DECREASE"


@pytest.mark.parametrize(
    "value",
    [
        -1,
        float("nan"),
        float("inf"),
        True,
    ],
)
def test_invalid_observation(value):
    with pytest.raises(DetectionError):
        Observation(NOW, value)


def test_invalid_share():
    with pytest.raises(DetectionError):
        detect_anomaly(
            "reaction_share",
            Observation(NOW, 1.5, sample_size=100),
            [],
        )


def test_naive_timestamp_rejected():
    with pytest.raises(DetectionError):
        Observation(
            NOW.replace(tzinfo=None),
            100,
        )


def test_misaligned_window_rejected():
    with pytest.raises(DetectionError):
        Observation(
            NOW + timedelta(seconds=15),
            100,
        )


def test_unknown_metric():
    with pytest.raises(DetectionError):
        detect_anomaly(
            "unsupported_metric",
            Observation(NOW, 100),
            [],
        )
