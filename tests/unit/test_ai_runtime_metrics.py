from datetime import UTC, datetime, timedelta
from math import isnan
from unittest.mock import MagicMock, patch

import pytest
from pymongo.errors import ConnectionFailure

from src.insights.metrics import AI_REGISTRY
from src.insights.runtime_metrics import (
    parse_gpu_metrics,
    refresh_gpu_metrics,
    refresh_queue_metrics,
)
from src.insights.schema import (
    ANOMALIES_COLLECTION,
    WORK_ITEMS_COLLECTION,
)

NOW = datetime(2026, 12, 16, 12, 30, tzinfo=UTC)


def metric_value(
    name: str,
    labels: dict[str, str] | None = None,
) -> float:
    value = AI_REGISTRY.get_sample_value(
        f"creator_ai_{name}",
        labels or {},
    )

    assert value is not None

    return value


def test_queue_metrics() -> None:
    database = MagicMock()

    database[WORK_ITEMS_COLLECTION].aggregate.return_value = [
        {
            "_id": "PENDING",
            "count": 5,
            "oldest": NOW - timedelta(seconds=120),
            "ready": 3,
            "retrying": 2,
        },
        {
            "_id": "COMPLETED",
            "count": 20,
            "oldest": NOW,
            "ready": 20,
            "retrying": 10,
        },
    ]

    database[ANOMALIES_COLLECTION].count_documents.return_value = 40

    assert refresh_queue_metrics(
        database,
        "synthetic",
        now=NOW,
    )

    labels = {"source": "synthetic"}

    assert (
        metric_value(
            "queue_items",
            {**labels, "status": "PENDING"},
        )
        == 5
    )

    assert (
        metric_value(
            "queue_items",
            {**labels, "status": "COMPLETED"},
        )
        == 20
    )

    assert (
        metric_value(
            "queue_items",
            {**labels, "status": "FAILED"},
        )
        == 0
    )

    assert metric_value("queue_ready", labels) == 3
    assert metric_value("queue_retrying", labels) == 2

    assert (
        metric_value(
            "queue_oldest_pending_seconds",
            labels,
        )
        == 120
    )

    assert metric_value("detected_anomalies", labels) == 40
    assert metric_value("queue_metrics_available", labels) == 1


def test_empty_queue() -> None:
    database = MagicMock()

    database[WORK_ITEMS_COLLECTION].aggregate.return_value = []

    database[ANOMALIES_COLLECTION].count_documents.return_value = 0

    assert refresh_queue_metrics(
        database,
        "synthetic",
        now=NOW,
    )

    labels = {"source": "synthetic"}

    assert (
        metric_value(
            "queue_items",
            {**labels, "status": "PENDING"},
        )
        == 0
    )

    assert metric_value("queue_ready", labels) == 0
    assert metric_value("queue_retrying", labels) == 0
    assert metric_value("queue_oldest_pending_seconds", labels) == 0


def test_queue_database_failure() -> None:
    database = MagicMock()

    database[WORK_ITEMS_COLLECTION].aggregate.side_effect = ConnectionFailure(
        "Controlled database failure."
    )

    assert not refresh_queue_metrics(
        database,
        "synthetic",
        now=NOW,
    )

    assert (
        metric_value(
            "queue_metrics_available",
            {"source": "synthetic"},
        )
        == 0
    )


def test_parse_gpu_metrics() -> None:
    used, total, utilization = parse_gpu_metrics("6734, 8151, 95\n")

    assert used == 6734 * 1024**2
    assert total == 8151 * 1024**2
    assert utilization == 0.95


@pytest.mark.parametrize(
    "output",
    [
        "",
        "N/A, 8151, 95",
        "-1, 8151, 95",
        "9000, 8151, 95",
        "1000, 8151, 101",
    ],
)
def test_invalid_gpu_metrics(output: str) -> None:
    with pytest.raises(ValueError):
        parse_gpu_metrics(output)


def test_gpu_metrics_refresh() -> None:
    with patch(
        "src.insights.runtime_metrics.subprocess.run",
    ) as command:
        command.return_value.stdout = "6734, 8151, 95"

        assert refresh_gpu_metrics()

    assert metric_value("gpu_metrics_available") == 1
    assert metric_value("gpu_memory_used_bytes") == 6734 * 1024**2
    assert metric_value("gpu_memory_total_bytes") == 8151 * 1024**2
    assert metric_value("gpu_utilization_ratio") == 0.95


def test_gpu_unavailable() -> None:
    with patch(
        "src.insights.runtime_metrics.subprocess.run",
        side_effect=FileNotFoundError,
    ):
        assert not refresh_gpu_metrics()

    assert metric_value("gpu_metrics_available") == 0
    assert isnan(metric_value("gpu_memory_used_bytes"))
    assert isnan(metric_value("gpu_utilization_ratio"))
