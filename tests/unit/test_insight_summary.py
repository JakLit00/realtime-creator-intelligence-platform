import pytest

from src.insights.llm import build_factual_summary


def make_anomaly(
    metric: str,
    direction: str,
) -> dict:
    baseline = 0.2
    observed = 0.4 if direction == "INCREASE" else 0.1

    return {
        "metric": metric,
        "direction": direction,
        "observed_value": observed,
        "baseline_value": baseline,
    }


@pytest.mark.parametrize(
    ("metric", "direction", "expected"),
    [
        (
            "message_count",
            "INCREASE",
            "Above baseline: message count.",
        ),
        (
            "viewer_avg",
            "DECREASE",
            "Below baseline: average viewer count.",
        ),
        (
            "technical_audio_share",
            "INCREASE",
            "Above baseline: audio report share.",
        ),
        (
            "unclassified_share",
            "DECREASE",
            "Below baseline: unclassified message share.",
        ),
    ],
)
def test_single_anomaly_summary(
    metric: str,
    direction: str,
    expected: str,
) -> None:
    anomalies = [make_anomaly(metric, direction)]

    assert build_factual_summary(anomalies) == expected


def test_mixed_signals_summary() -> None:
    anomalies = [
        make_anomaly("message_count", "INCREASE"),
        make_anomaly("question_share", "INCREASE"),
        make_anomaly("negative_feedback_share", "INCREASE"),
        make_anomaly("reaction_share", "DECREASE"),
    ]

    expected = (
        "Above baseline: message count, negative feedback share, "
        "question share. Below baseline: reaction share."
    )

    assert build_factual_summary(anomalies) == expected


def test_summary_is_independent_of_input_order() -> None:
    anomalies = [
        make_anomaly("question_share", "INCREASE"),
        make_anomaly("negative_feedback_share", "INCREASE"),
        make_anomaly("reaction_share", "DECREASE"),
    ]

    assert build_factual_summary(anomalies) == build_factual_summary(list(reversed(anomalies)))


def test_mixed_technical_summary() -> None:
    anomalies = [
        make_anomaly("technical_audio_share", "INCREASE"),
        make_anomaly("technical_connection_share", "DECREASE"),
    ]

    assert build_factual_summary(anomalies) == (
        "Above baseline: audio report share. Below baseline: connection report share."
    )
