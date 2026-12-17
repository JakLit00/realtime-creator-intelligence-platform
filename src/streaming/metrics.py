import json
from collections.abc import Mapping
from datetime import datetime
from math import nan
from typing import Any

from prometheus_client import (
    CollectorRegistry,
    Gauge,
    GCCollector,
    PlatformCollector,
    ProcessCollector,
)

QUERY_NAMES = (
    "chat",
    "audience",
    "source_health",
    "dlq",
)

STREAMING_REGISTRY = CollectorRegistry()

ProcessCollector(registry=STREAMING_REGISTRY)
PlatformCollector(registry=STREAMING_REGISTRY)
GCCollector(registry=STREAMING_REGISTRY)


def parse_offsets(
    value: Any,
) -> dict[tuple[str, str], int] | None:
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return None

    if not isinstance(value, dict) or not value:
        return None

    offsets: dict[tuple[str, str], int] = {}

    for topic, partitions in value.items():
        if not isinstance(topic, str):
            return None

        if not isinstance(partitions, dict) or not partitions:
            return None

        for partition, offset in partitions.items():
            if type(offset) is not int or offset < 0:
                return None

            offsets[(topic, str(partition))] = offset

    return offsets


def calculate_offset_lag(
    sources: list[dict[str, Any]],
) -> int | None:
    if not sources:
        return None

    total = 0

    for source in sources:
        latest = parse_offsets(source.get("latestOffset"))
        consumed = parse_offsets(source.get("endOffset"))

        if latest is None or consumed is None:
            return None

        if latest.keys() != consumed.keys():
            return None

        for partition in latest:
            difference = latest[partition] - consumed[partition]

            if difference < 0:
                return None

            total += difference

    return total


def numeric_value(value: Any) -> float:
    if type(value) not in (int, float):
        return nan

    return float(value)


def timestamp_seconds(value: Any) -> float:
    if not isinstance(value, str):
        return nan

    try:
        timestamp = datetime.fromisoformat(value)

        if timestamp.tzinfo is None:
            return nan

        return timestamp.timestamp()

    except ValueError:
        return nan


def sum_state_metric(
    operators: list[dict[str, Any]],
    field: str,
) -> float:
    return sum(numeric_value(operator.get(field)) for operator in operators)


class SparkMetrics:
    def __init__(
        self,
        registry: CollectorRegistry,
    ) -> None:
        definitions = {
            "query_active": "Whether the streaming query is active.",
            "progress_available": "Whether query progress is available.",
            "batch_id": "Latest reported streaming batch identifier.",
            "input_rows": "Input rows in the latest reported trigger.",
            "input_rows_per_second": "Latest reported input rate.",
            "processed_rows_per_second": "Latest reported processing rate.",
            "trigger_duration_seconds": "Latest reported trigger duration.",
            "state_rows": "Total rows across state operators.",
            "watermark_dropped_rows": "Rows dropped by watermark in the latest trigger.",
            "state_removed_rows": "Rows removed from state in the latest trigger.",
            "kafka_offset_lag": "Kafka offset lag at the last reported progress.",
            "last_progress_timestamp_seconds": "Latest reported trigger timestamp.",
        }

        self.metrics = {
            name: Gauge(
                f"creator_streaming_{name}",
                description,
                ["query"],
                registry=registry,
            )
            for name, description in definitions.items()
        }

        for query in QUERY_NAMES:
            for name, metric in self.metrics.items():
                initial = 0 if name in {"query_active", "progress_available"} else nan

                metric.labels(query=query).set(initial)

    def set_metric(
        self,
        name: str,
        query: str,
        value: float,
    ) -> None:
        if query not in QUERY_NAMES:
            raise ValueError("Unsupported streaming query.")

        self.metrics[name].labels(query=query).set(value)

    def set_active(
        self,
        query: str,
        active: bool,
    ) -> None:
        self.set_metric(
            "query_active",
            query,
            int(active),
        )

    def observe(
        self,
        query: str,
        progress: Mapping[str, Any] | None,
    ) -> None:
        if progress is None:
            self.set_metric("progress_available", query, 0)
            return

        self.set_metric("progress_available", query, 1)

        self.set_metric(
            "batch_id",
            query,
            numeric_value(progress.get("batchId")),
        )

        self.set_metric(
            "input_rows",
            query,
            numeric_value(progress.get("numInputRows")),
        )

        self.set_metric(
            "input_rows_per_second",
            query,
            numeric_value(progress.get("inputRowsPerSecond")),
        )

        self.set_metric(
            "processed_rows_per_second",
            query,
            numeric_value(progress.get("processedRowsPerSecond")),
        )

        durations = progress.get("durationMs", {})

        self.set_metric(
            "trigger_duration_seconds",
            query,
            numeric_value(durations.get("triggerExecution")) / 1000,
        )

        operators = progress.get("stateOperators", [])

        self.set_metric(
            "state_rows",
            query,
            sum_state_metric(operators, "numRowsTotal"),
        )

        self.set_metric(
            "watermark_dropped_rows",
            query,
            sum_state_metric(
                operators,
                "numRowsDroppedByWatermark",
            ),
        )

        self.set_metric(
            "state_removed_rows",
            query,
            sum_state_metric(operators, "numRowsRemoved"),
        )

        lag = calculate_offset_lag(progress.get("sources", []))

        self.set_metric(
            "kafka_offset_lag",
            query,
            nan if lag is None else lag,
        )

        self.set_metric(
            "last_progress_timestamp_seconds",
            query,
            timestamp_seconds(progress.get("timestamp")),
        )


STREAMING_METRICS = SparkMetrics(STREAMING_REGISTRY)
