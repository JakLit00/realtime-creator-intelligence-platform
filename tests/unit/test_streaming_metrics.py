from math import isnan

import pytest
from prometheus_client import CollectorRegistry

from src.streaming.metrics import (
    QUERY_NAMES,
    SparkMetrics,
    calculate_offset_lag,
    parse_offsets,
)


def test_parse_offsets() -> None:
    result = parse_offsets('{"topic-a": {"0": 100, "1": 200}}')

    assert result == {
        ("topic-a", "0"): 100,
        ("topic-a", "1"): 200,
    }


@pytest.mark.parametrize(
    "value",
    [
        None,
        "",
        "null",
        "invalid",
        {},
        {"topic-a": {"0": -1}},
        {"topic-a": {"0": True}},
    ],
)
def test_invalid_offsets(value: object) -> None:
    assert parse_offsets(value) is None


def test_calculate_offset_lag() -> None:
    sources = [
        {
            "latestOffset": {"topic-a": {"0": 100, "1": 200}},
            "endOffset": {"topic-a": {"0": 90, "1": 170}},
        },
        {
            "latestOffset": {"topic-b": {"0": 50}},
            "endOffset": {"topic-b": {"0": 45}},
        },
    ]

    assert calculate_offset_lag(sources) == 45


def test_zero_offset_lag() -> None:
    sources = [
        {
            "latestOffset": '{"topic-a": {"0": 100}}',
            "endOffset": '{"topic-a": {"0": 100}}',
        }
    ]

    assert calculate_offset_lag(sources) == 0


def test_unavailable_offset_lag() -> None:
    assert calculate_offset_lag([]) is None

    assert (
        calculate_offset_lag(
            [
                {
                    "latestOffset": None,
                    "endOffset": {"topic-a": {"0": 50}},
                }
            ]
        )
        is None
    )


def test_offset_partition_mismatch() -> None:
    assert (
        calculate_offset_lag(
            [
                {
                    "latestOffset": {"topic-a": {"0": 100, "1": 200}},
                    "endOffset": {"topic-a": {"0": 90}},
                }
            ]
        )
        is None
    )


def test_initial_metrics() -> None:
    registry = CollectorRegistry()

    SparkMetrics(registry)

    for query in QUERY_NAMES:
        labels = {"query": query}

        assert (
            registry.get_sample_value(
                "creator_streaming_query_active",
                labels,
            )
            == 0
        )

        assert (
            registry.get_sample_value(
                "creator_streaming_progress_available",
                labels,
            )
            == 0
        )

        assert isnan(
            registry.get_sample_value(
                "creator_streaming_kafka_offset_lag",
                labels,
            )
        )


def test_streaming_progress_metrics() -> None:
    registry = CollectorRegistry()
    metrics = SparkMetrics(registry)

    progress = {
        "batchId": 15,
        "timestamp": "2026-12-16T12:00:00Z",
        "numInputRows": 1000,
        "inputRowsPerSecond": 200.0,
        "processedRowsPerSecond": 500.0,
        "durationMs": {
            "triggerExecution": 2000,
        },
        "stateOperators": [
            {
                "numRowsTotal": 100,
                "numRowsDroppedByWatermark": 2,
                "numRowsRemoved": 10,
            },
            {
                "numRowsTotal": 50,
                "numRowsDroppedByWatermark": 3,
                "numRowsRemoved": 5,
            },
        ],
        "sources": [
            {
                "latestOffset": {"creator.chat.signals.v1": {"0": 1100}},
                "endOffset": {"creator.chat.signals.v1": {"0": 1000}},
            }
        ],
    }

    metrics.set_active("chat", True)
    metrics.observe("chat", progress)

    expected = {
        "query_active": 1,
        "progress_available": 1,
        "batch_id": 15,
        "input_rows": 1000,
        "input_rows_per_second": 200,
        "processed_rows_per_second": 500,
        "trigger_duration_seconds": 2,
        "state_rows": 150,
        "watermark_dropped_rows": 5,
        "state_removed_rows": 15,
        "kafka_offset_lag": 100,
    }

    for name, value in expected.items():
        assert (
            registry.get_sample_value(
                f"creator_streaming_{name}",
                {"query": "chat"},
            )
            == value
        )

    metrics.set_active("chat", False)

    assert (
        registry.get_sample_value(
            "creator_streaming_query_active",
            {"query": "chat"},
        )
        == 0
    )


def test_repeated_progress_does_not_accumulate() -> None:
    registry = CollectorRegistry()
    metrics = SparkMetrics(registry)

    progress = {
        "batchId": 5,
        "numInputRows": 100,
    }

    metrics.observe("chat", progress)
    metrics.observe("chat", progress)

    assert (
        registry.get_sample_value(
            "creator_streaming_input_rows",
            {"query": "chat"},
        )
        == 100
    )


def test_unsupported_query() -> None:
    registry = CollectorRegistry()
    metrics = SparkMetrics(registry)

    with pytest.raises(ValueError):
        metrics.set_active("unknown", True)
