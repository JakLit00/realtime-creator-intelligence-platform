from collections import defaultdict
from dataclasses import dataclass
from datetime import datetime, timedelta
from typing import Any

from src.insights.lifecycle import (
    ChatActivity,
    LifecycleAssessment,
    LifecycleLabel,
    classify_lifecycle,
)

MINUTE = timedelta(minutes=1)
RECONNECT_GRACE = timedelta(minutes=5)
FINALIZATION_DELAY = timedelta(minutes=2)


@dataclass(frozen=True)
class LifecycleEpisode:
    offline_at: datetime
    reconnect_at: datetime | None
    before: ChatActivity | None
    offline: ChatActivity | None
    assessment: LifecycleAssessment


def summarize_chat(
    windows: list[datetime],
    indexed_chat: dict[datetime, dict[str, Any]],
) -> ChatActivity | None:
    if not windows or any(window not in indexed_chat for window in windows):
        return None

    records = [indexed_chat[window] for window in windows]

    return ChatActivity(
        minutes=len(records),
        message_count=sum(row["message_count"] for row in records),
        classified_count=sum(row["classified_count"] for row in records),
        farewell_count=sum(row.get("farewell_count", 0) for row in records),
        farewell_evaluated_count=sum(row.get("farewell_evaluated_count", 0) for row in records),
        question_count=sum(row["question_count"] for row in records),
        technical_issue_count=sum(row["technical_issue_count"] for row in records),
    )


def has_only_status(
    rows: list[dict[str, Any]],
    status: str,
) -> bool:
    return len(rows) == 1 and rows[0]["status"] == status


def overlaps_source_gap(
    gaps: list[dict[str, Any]],
    start: datetime,
    end: datetime,
) -> bool:
    return any(
        gap["gap_start"] < end and (gap["gap_end"] is None or gap["gap_end"] > start)
        for gap in gaps
        if gap["transport"] in {"HELIX", "EVENTSUB"}
    )


def unknown(reason: str) -> LifecycleAssessment:
    return LifecycleAssessment(
        LifecycleLabel.UNKNOWN,
        reason,
    )


def analyze_lifecycle_history(
    chat: list[dict[str, Any]],
    audience: list[dict[str, Any]],
    gaps: list[dict[str, Any]],
    *,
    end: datetime,
) -> list[LifecycleEpisode]:
    """Analyze finalized historical windows for one selected creator."""
    indexed_chat = {row["window_start"]: row for row in chat}

    if len(indexed_chat) != len(chat):
        raise ValueError("Duplicate chat windows.")

    indexed_audience: dict[datetime, list[dict[str, Any]]] = defaultdict(list)

    for row in audience:
        indexed_audience[row["window_start"]].append(row)

    episodes: list[LifecycleEpisode] = []

    for start in sorted(indexed_audience):
        previous_rows = indexed_audience.get(start - MINUTE, [])

        if not has_only_status(previous_rows, "ONLINE"):
            continue

        current_rows = indexed_audience[start]

        offline_rows = [row for row in current_rows if row["status"] == "OFFLINE"]

        if not offline_rows:
            continue

        offline_at = min(row["first_observed_at"] for row in offline_rows)

        deadline = offline_at + RECONNECT_GRACE

        reconnect_candidates = [
            row["first_observed_at"]
            for offset in range(6)
            for row in indexed_audience.get(start + offset * MINUTE, [])
            if row["status"] == "ONLINE" and offline_at < row["first_observed_at"] <= deadline
        ]

        reconnect_at = min(
            reconnect_candidates,
            default=None,
        )

        baseline_windows = [start - offset * MINUTE for offset in (3, 2, 1)]

        offline_windows: list[datetime] = []

        for offset in range(1, 5):
            window = start + offset * MINUTE

            if window + MINUTE > deadline:
                break

            if reconnect_at is not None and window + MINUTE > reconnect_at:
                break

            rows = indexed_audience.get(window, [])

            if not has_only_status(rows, "OFFLINE"):
                break

            offline_windows.append(window)

        before = summarize_chat(
            baseline_windows,
            indexed_chat,
        )

        offline = summarize_chat(
            offline_windows,
            indexed_chat,
        )

        baseline_online = all(
            has_only_status(
                indexed_audience.get(window, []),
                "ONLINE",
            )
            for window in baseline_windows
        )

        ambiguous_transition = any(
            row["status"] == "ONLINE"
            and row["first_observed_at"] <= offline_at <= row["last_observed_at"]
            for row in current_rows
        )

        evidence_end = reconnect_at or deadline

        observed_offsets = [
            offset
            for offset in range(6)
            if any(
                row["first_observed_at"] <= evidence_end
                for row in indexed_audience.get(
                    start + offset * MINUTE,
                    [],
                )
            )
        ]

        audience_gap = any(
            not indexed_audience.get(start + offset * MINUTE)
            for offset in range(max(observed_offsets, default=0) + 1)
        )

        source_gap = overlaps_source_gap(
            gaps,
            baseline_windows[0],
            evidence_end,
        )

        if ambiguous_transition:
            assessment = unknown("AMBIGUOUS_TRANSITION_WINDOW")

        elif source_gap or audience_gap or not baseline_online:
            assessment = unknown("INSUFFICIENT_SOURCE_COVERAGE")

        elif reconnect_at is None and end < deadline + FINALIZATION_DELAY:
            assessment = unknown("GRACE_PERIOD_INCOMPLETE")

        elif len(offline_windows) < 2:
            assessment = unknown("INSUFFICIENT_OFFLINE_WINDOWS")

        elif before is None or offline is None:
            assessment = unknown("MISSING_CHAT_WINDOWS")

        else:
            assessment = classify_lifecycle(
                before,
                offline,
                coverage_sufficient=True,
                reconnected=reconnect_at is not None,
            )

        episodes.append(
            LifecycleEpisode(
                offline_at=offline_at,
                reconnect_at=reconnect_at,
                before=before,
                offline=offline,
                assessment=assessment,
            )
        )

    return episodes
