from collections import defaultdict
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import Any

from src.dashboard.repository import DashboardScope
from src.serving.schema import (
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)


@dataclass(frozen=True)
class ChatKPIs:
    observed_windows: int
    message_count: int | None
    classified_count: int | None
    classification_coverage: float | None
    messages_per_observed_minute: float | None
    intent_counts: dict[str, int]
    intent_shares: dict[str, float | None]
    technical_counts: dict[str, int]
    technical_shares: dict[str, float | None]
    latest_window_end: datetime | None


@dataclass(frozen=True)
class AudienceKPIs:
    observed_windows: int
    online_windows: int
    offline_windows: int
    snapshot_count: int
    viewer_sample_count: int
    average_viewers: float | None
    peak_viewers: int | None
    latest_viewers: int | None
    latest_status: str | None
    latest_observed_at: datetime | None


@dataclass(frozen=True)
class QualityKPIs:
    recorded_gaps: int
    open_gaps: int
    affected_seconds: float
    affected_seconds_by_transport: dict[str, float]


@dataclass(frozen=True)
class IntelligenceKPIs:
    anomaly_groups: int
    anomalies: int
    completed_insights: int
    pending_insights: int
    failed_insights: int
    missing_completed_insights: int


def safe_ratio(
    numerator: int | float,
    denominator: int | float,
) -> float | None:
    if denominator <= 0:
        return None

    return numerator / denominator


def calculate_chat_kpis(
    rows: list[dict[str, Any]],
) -> ChatKPIs:
    total = sum(row["message_count"] for row in rows)

    classified = sum(row["classified_count"] for row in rows)

    intent_counts = {field: sum(row[field] for row in rows) for field in INTENT_COUNT_FIELDS}

    technical_counts = {field: sum(row[field] for row in rows) for field in TECHNICAL_COUNT_FIELDS}

    technical_total = intent_counts["technical_issue_count"]

    return ChatKPIs(
        observed_windows=len(rows),
        message_count=total if rows else None,
        classified_count=classified if rows else None,
        classification_coverage=safe_ratio(
            classified,
            total,
        ),
        messages_per_observed_minute=safe_ratio(
            total,
            len(rows),
        ),
        intent_counts=intent_counts,
        intent_shares={field: safe_ratio(count, total) for field, count in intent_counts.items()},
        technical_counts=technical_counts,
        technical_shares={
            field: safe_ratio(count, technical_total) for field, count in technical_counts.items()
        },
        latest_window_end=max(
            (row["window_end"] for row in rows),
            default=None,
        ),
    )


def calculate_audience_kpis(
    rows: list[dict[str, Any]],
) -> AudienceKPIs:
    online = [row for row in rows if row["status"] == "ONLINE"]

    valid_samples = [
        row for row in online if (row["viewer_sample_count"] > 0 and row["viewer_avg"] is not None)
    ]

    sample_count = sum(row["viewer_sample_count"] for row in valid_samples)

    weighted_total = sum(row["viewer_avg"] * row["viewer_sample_count"] for row in valid_samples)

    latest = max(
        rows,
        key=lambda row: row["last_observed_at"],
        default=None,
    )

    return AudienceKPIs(
        observed_windows=len(rows),
        online_windows=len(online),
        offline_windows=sum(row["status"] == "OFFLINE" for row in rows),
        snapshot_count=sum(row["snapshot_count"] for row in rows),
        viewer_sample_count=sample_count,
        average_viewers=safe_ratio(
            weighted_total,
            sample_count,
        ),
        peak_viewers=max(
            (row["viewer_max"] for row in valid_samples if row["viewer_max"] is not None),
            default=None,
        ),
        latest_viewers=(
            latest["viewer_latest"] if latest is not None and latest["status"] == "ONLINE" else None
        ),
        latest_status=(latest["status"] if latest is not None else None),
        latest_observed_at=(latest["last_observed_at"] if latest is not None else None),
    )


def merge_intervals(
    intervals: list[tuple[datetime, datetime]],
) -> list[tuple[datetime, datetime]]:
    merged: list[tuple[datetime, datetime]] = []

    for start, end in sorted(intervals):
        if start >= end:
            continue

        if not merged or start > merged[-1][1]:
            merged.append((start, end))
            continue

        previous_start, previous_end = merged[-1]

        merged[-1] = (
            previous_start,
            max(previous_end, end),
        )

    return merged


def interval_duration(
    intervals: list[tuple[datetime, datetime]],
) -> float:
    return sum((end - start).total_seconds() for start, end in merge_intervals(intervals))


def calculate_quality_kpis(
    gaps: list[dict[str, Any]],
    scope: DashboardScope,
    *,
    now: datetime | None = None,
) -> QualityKPIs:
    current_time = datetime.now(UTC) if now is None else now

    if current_time.utcoffset() is None:
        raise ValueError("Timezone-aware current time is required.")

    effective_end = min(
        scope.end,
        current_time,
    )

    intervals: list[tuple[datetime, datetime]] = []

    by_transport: dict[
        str,
        list[tuple[datetime, datetime]],
    ] = defaultdict(list)

    recorded_gaps = 0
    open_gaps = 0

    for gap in gaps:
        start = max(
            scope.start,
            gap["gap_start"],
        )

        end = min(
            effective_end,
            gap["gap_end"] or effective_end,
        )

        if start >= end:
            continue

        recorded_gaps += 1

        if gap["gap_end"] is None:
            open_gaps += 1

        interval = (start, end)

        intervals.append(interval)

        by_transport[gap["transport"]].append(interval)

    return QualityKPIs(
        recorded_gaps=recorded_gaps,
        open_gaps=open_gaps,
        affected_seconds=interval_duration(
            intervals,
        ),
        affected_seconds_by_transport={
            transport: interval_duration(values) for transport, values in by_transport.items()
        },
    )


def calculate_intelligence_kpis(
    groups: list[dict[str, Any]],
) -> IntelligenceKPIs:
    return IntelligenceKPIs(
        anomaly_groups=len(groups),
        anomalies=sum(len(group["anomalies"]) for group in groups),
        completed_insights=sum(
            group["status"] == "COMPLETED" and group.get("insight") is not None for group in groups
        ),
        pending_insights=sum(group["status"] == "PENDING" for group in groups),
        failed_insights=sum(group["status"] == "FAILED" for group in groups),
        missing_completed_insights=sum(
            group["status"] == "COMPLETED" and group.get("insight") is None for group in groups
        ),
    )
