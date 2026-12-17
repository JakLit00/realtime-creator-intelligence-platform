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
            "Message count: 0.4 vs 0.2 baseline (+0.2).",
        ),
        (
            "viewer_avg",
            "DECREASE",
            "Average viewer count: 0.1 vs 0.2 baseline (-0.1).",
        ),
        (
            "technical_audio_share",
            "INCREASE",
            "Audio report share: 40.0% vs 20.0% baseline (+20.0 pp).",
        ),
        (
            "unclassified_share",
            "DECREASE",
            "Unclassified message share: 10.0% vs 20.0% baseline (-10.0 pp).",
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
        "Message count: 0.4 vs 0.2 baseline (+0.2). "
        "Negative feedback share: 40.0% vs 20.0% baseline (+20.0 pp). "
        "Question share: 40.0% vs 20.0% baseline (+20.0 pp). "
        "Reaction share: 10.0% vs 20.0% baseline (-10.0 pp)."
    )

    assert build_factual_summary(anomalies) == expected


def test_summary_is_independent_of_input_order() -> None:
    anomalies = [
        make_anomaly("question_share", "INCREASE"),
        make_anomaly("negative_feedback_share", "INCREASE"),
        make_anomaly("reaction_share", "DECREASE"),
        make_anomaly("positive_feedback_share", "INCREASE"),
        make_anomaly("message_count", "INCREASE"),
        make_anomaly("unclassified_share", "INCREASE"),
    ]

    summary = build_factual_summary(anomalies)

    assert summary == build_factual_summary(list(reversed(anomalies)))
    assert summary.endswith("1 additional changes in the evidence table.")
    assert len(summary) <= 600


def test_mixed_technical_summary() -> None:
    anomalies = [
        make_anomaly("technical_audio_share", "INCREASE"),
        make_anomaly("technical_connection_share", "DECREASE"),
    ]

    assert build_factual_summary(anomalies) == (
        "Audio report share: 40.0% vs 20.0% baseline (+20.0 pp). "
        "Connection report share: 10.0% vs 20.0% baseline (-10.0 pp)."
    )
