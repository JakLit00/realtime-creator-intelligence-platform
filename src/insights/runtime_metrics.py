import subprocess
from datetime import UTC, datetime
from math import nan
from typing import Any

from prometheus_client import Counter, Gauge, Histogram
from pymongo.database import Database
from pymongo.errors import PyMongoError

from src.insights.detector import DETECTOR_VERSIONS
from src.insights.metrics import AI_REGISTRY
from src.insights.schema import (
    ANOMALIES_COLLECTION,
    WORK_ITEMS_COLLECTION,
)

SOURCES = ("twitch", "synthetic")

WORK_ITEM_STATUSES = (
    "NO_ANOMALY",
    "SUPPRESSED",
    "PENDING",
    "COMPLETED",
    "FAILED",
)

WORKER_RUNNING = Gauge(
    "creator_ai_worker_running",
    "Whether the AI worker thread is running.",
    ["worker"],
    registry=AI_REGISTRY,
)

DETECTION_WINDOWS = Counter(
    "creator_ai_detection_windows",
    "Processed detection windows by status.",
    ["status"],
    registry=AI_REGISTRY,
)

DETECTION_DURATION = Histogram(
    "creator_ai_detection_batch_duration_seconds",
    "Detection batch execution duration.",
    buckets=(0.1, 0.5, 1, 2, 5, 10, 20, 30, 60),
    registry=AI_REGISTRY,
)

GENERATION_OUTCOMES = Counter(
    "creator_ai_generation_outcomes",
    "Generation work item outcomes.",
    ["status"],
    registry=AI_REGISTRY,
)

DATABASE_FAILURES = Counter(
    "creator_ai_database_failures",
    "Database failures by worker.",
    ["worker"],
    registry=AI_REGISTRY,
)

QUEUE_ITEMS = Gauge(
    "creator_ai_queue_items",
    "Persisted work items by source and status.",
    ["source", "status"],
    registry=AI_REGISTRY,
)

QUEUE_AVAILABLE = Gauge(
    "creator_ai_queue_metrics_available",
    "Whether the queue snapshot is available.",
    ["source"],
    registry=AI_REGISTRY,
)

QUEUE_READY = Gauge(
    "creator_ai_queue_ready",
    "Pending work items eligible for generation.",
    ["source"],
    registry=AI_REGISTRY,
)

QUEUE_RETRYING = Gauge(
    "creator_ai_queue_retrying",
    "Pending work items with previous generation attempts.",
    ["source"],
    registry=AI_REGISTRY,
)

QUEUE_OLDEST_PENDING = Gauge(
    "creator_ai_queue_oldest_pending_seconds",
    "Age of the oldest pending work item.",
    ["source"],
    registry=AI_REGISTRY,
)

QUEUE_SNAPSHOT_TIMESTAMP = Gauge(
    "creator_ai_queue_snapshot_timestamp_seconds",
    "Timestamp of the latest successful queue snapshot.",
    ["source"],
    registry=AI_REGISTRY,
)

DETECTED_ANOMALIES = Gauge(
    "creator_ai_detected_anomalies",
    "Persisted anomaly records for the active detector version.",
    ["source"],
    registry=AI_REGISTRY,
)

GPU_AVAILABLE = Gauge(
    "creator_ai_gpu_metrics_available",
    "Whether GPU measurements are available.",
    registry=AI_REGISTRY,
)

GPU_MEMORY_USED = Gauge(
    "creator_ai_gpu_memory_used_bytes",
    "GPU memory currently in use.",
    registry=AI_REGISTRY,
)

GPU_MEMORY_TOTAL = Gauge(
    "creator_ai_gpu_memory_total_bytes",
    "Total GPU memory capacity.",
    registry=AI_REGISTRY,
)

GPU_UTILIZATION = Gauge(
    "creator_ai_gpu_utilization_ratio",
    "GPU utilization expressed as a ratio.",
    registry=AI_REGISTRY,
)

for worker in ("detection", "generation"):
    WORKER_RUNNING.labels(worker=worker).set(0)
    DATABASE_FAILURES.labels(worker=worker)

for status in WORK_ITEM_STATUSES:
    DETECTION_WINDOWS.labels(status=status)

for status in ("PENDING", "FAILED", "COMPLETED", "SUPPRESSED"):
    GENERATION_OUTCOMES.labels(status=status)

for source in SOURCES:
    QUEUE_AVAILABLE.labels(source=source).set(0)

    for metric in (
        QUEUE_READY,
        QUEUE_RETRYING,
        QUEUE_OLDEST_PENDING,
        QUEUE_SNAPSHOT_TIMESTAMP,
        DETECTED_ANOMALIES,
    ):
        metric.labels(source=source).set(nan)

    for status in WORK_ITEM_STATUSES:
        QUEUE_ITEMS.labels(
            source=source,
            status=status,
        ).set(nan)

for metric in (
    GPU_MEMORY_USED,
    GPU_MEMORY_TOTAL,
    GPU_UTILIZATION,
):
    metric.set(nan)


def refresh_queue_metrics(
    database: Database[dict[str, Any]],
    source: str,
    *,
    now: datetime | None = None,
) -> bool:
    if source not in SOURCES:
        raise ValueError("Invalid source.")

    current_time = datetime.now(UTC) if now is None else now

    scope = {
        "source": source,
        "detector_version": {"$in": list(DETECTOR_VERSIONS)},
    }

    pipeline = [
        {"$match": scope},
        {
            "$group": {
                "_id": "$status",
                "count": {"$sum": 1},
                "oldest": {"$min": "$created_at"},
                "ready": {
                    "$sum": {
                        "$cond": [
                            {
                                "$lte": [
                                    "$next_attempt_at",
                                    current_time,
                                ]
                            },
                            1,
                            0,
                        ]
                    }
                },
                "retrying": {
                    "$sum": {
                        "$cond": [
                            {"$gt": ["$attempt_count", 0]},
                            1,
                            0,
                        ]
                    }
                },
            }
        },
    ]

    try:
        rows = list(
            database[WORK_ITEMS_COLLECTION].aggregate(
                pipeline,
                maxTimeMS=5000,
            )
        )

        anomaly_count = database[ANOMALIES_COLLECTION].count_documents(
            scope,
            maxTimeMS=5000,
        )

    except PyMongoError:
        QUEUE_AVAILABLE.labels(source=source).set(0)
        return False

    counts = dict.fromkeys(WORK_ITEM_STATUSES, 0)

    ready = 0
    retrying = 0
    oldest_pending_seconds = 0.0

    for row in rows:
        status = row["_id"]

        if status not in counts:
            raise ValueError("Unexpected work item status.")

        counts[status] = row["count"]

        if status != "PENDING":
            continue

        ready = row["ready"]
        retrying = row["retrying"]
        oldest = row["oldest"]

        if oldest.tzinfo is None:
            oldest = oldest.replace(tzinfo=UTC)

        oldest_pending_seconds = max(
            0.0,
            (current_time - oldest).total_seconds(),
        )

    for status, count in counts.items():
        QUEUE_ITEMS.labels(
            source=source,
            status=status,
        ).set(count)

    QUEUE_READY.labels(source=source).set(ready)

    QUEUE_RETRYING.labels(source=source).set(retrying)

    QUEUE_OLDEST_PENDING.labels(
        source=source,
    ).set(oldest_pending_seconds)

    DETECTED_ANOMALIES.labels(
        source=source,
    ).set(anomaly_count)

    QUEUE_SNAPSHOT_TIMESTAMP.labels(
        source=source,
    ).set(current_time.timestamp())

    QUEUE_AVAILABLE.labels(source=source).set(1)

    return True


def parse_gpu_metrics(
    output: str,
) -> tuple[int, int, float]:
    used, total, utilization = (int(value.strip()) for value in output.strip().split(","))

    if not 0 <= used <= total or total <= 0:
        raise ValueError("Invalid GPU memory measurement.")

    if not 0 <= utilization <= 100:
        raise ValueError("Invalid GPU utilization.")

    mib = 1024**2

    return (
        used * mib,
        total * mib,
        utilization / 100,
    )


def refresh_gpu_metrics() -> bool:
    try:
        result = subprocess.run(
            [
                "nvidia-smi",
                "--id=0",
                "--query-gpu=memory.used,memory.total,utilization.gpu",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=5,
            check=True,
            creationflags=getattr(
                subprocess,
                "CREATE_NO_WINDOW",
                0,
            ),
        )

        used, total, utilization = parse_gpu_metrics(
            result.stdout,
        )

    except (
        OSError,
        ValueError,
        subprocess.SubprocessError,
    ):
        GPU_AVAILABLE.set(0)
        GPU_MEMORY_USED.set(nan)
        GPU_MEMORY_TOTAL.set(nan)
        GPU_UTILIZATION.set(nan)

        return False

    GPU_MEMORY_USED.set(used)
    GPU_MEMORY_TOTAL.set(total)
    GPU_UTILIZATION.set(utilization)
    GPU_AVAILABLE.set(1)

    return True
