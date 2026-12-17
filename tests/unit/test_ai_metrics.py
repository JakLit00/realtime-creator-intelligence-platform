import pytest

from src.insights.metrics import (
    AI_REGISTRY,
    INSIGHT_CACHE_HITS,
    observe_generation,
)


def metric_value(
    name: str,
    labels: dict[str, str] | None = None,
) -> float:
    value = AI_REGISTRY.get_sample_value(
        name,
        labels or {},
    )

    assert value is not None

    return value


def test_successful_generation_metrics() -> None:
    labels = {"result": "success"}

    before = metric_value(
        "creator_ai_llm_generation_attempts_total",
        labels,
    )

    histogram_before = metric_value(
        "creator_ai_llm_generation_duration_seconds_count",
        labels,
    )

    with observe_generation():
        assert metric_value("creator_ai_llm_active") == 1

    assert metric_value("creator_ai_llm_active") == 0

    assert (
        metric_value(
            "creator_ai_llm_generation_attempts_total",
            labels,
        )
        == before + 1
    )

    assert (
        metric_value(
            "creator_ai_llm_generation_duration_seconds_count",
            labels,
        )
        == histogram_before + 1
    )


def test_failed_generation_metrics() -> None:
    labels = {"result": "failure"}

    before = metric_value(
        "creator_ai_llm_generation_attempts_total",
        labels,
    )

    histogram_before = metric_value(
        "creator_ai_llm_generation_duration_seconds_count",
        labels,
    )

    with (
        pytest.raises(RuntimeError),
        observe_generation(),
    ):
        assert metric_value("creator_ai_llm_active") == 1

        raise RuntimeError("Controlled generation failure.")

    assert metric_value("creator_ai_llm_active") == 0

    assert (
        metric_value(
            "creator_ai_llm_generation_attempts_total",
            labels,
        )
        == before + 1
    )

    assert (
        metric_value(
            "creator_ai_llm_generation_duration_seconds_count",
            labels,
        )
        == histogram_before + 1
    )


def test_cache_hit_is_not_generation() -> None:
    cache_before = metric_value(
        "creator_ai_insight_cache_hits_total",
    )

    success_before = metric_value(
        "creator_ai_llm_generation_attempts_total",
        {"result": "success"},
    )

    failure_before = metric_value(
        "creator_ai_llm_generation_attempts_total",
        {"result": "failure"},
    )

    INSIGHT_CACHE_HITS.inc()

    assert (
        metric_value(
            "creator_ai_insight_cache_hits_total",
        )
        == cache_before + 1
    )

    assert (
        metric_value(
            "creator_ai_llm_generation_attempts_total",
            {"result": "success"},
        )
        == success_before
    )

    assert (
        metric_value(
            "creator_ai_llm_generation_attempts_total",
            {"result": "failure"},
        )
        == failure_before
    )
