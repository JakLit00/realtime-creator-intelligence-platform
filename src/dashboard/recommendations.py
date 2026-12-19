from collections import defaultdict
from datetime import datetime, timedelta
from typing import Any

from src.dashboard.repository import DashboardData
from src.insights.llm import ACTIONS, NO_ACTION
from src.insights.signals import highlight_ratio

MINUTE = timedelta(minutes=1)
FOLLOW_UP_MINUTES = 5

FOLLOW_UP_METRICS = {
    ACTIONS["check_audio"]: "technical_audio_share",
    ACTIONS["check_video"]: "technical_video_share",
    ACTIONS["check_connection"]: "technical_connection_share",
    ACTIONS["check_diagnostics"]: "technical_issue_share",
    ACTIONS["review_audience"]: "viewer_avg",
    ACTIONS["clarify_topic"]: "question_share",
    ACTIONS["recap_topic"]: "question_share",
    ACTIONS["ask_content"]: "content_request_share",
    ACTIONS["poll_content"]: "content_request_share",
    ACTIONS["ask_feedback"]: "negative_feedback_share",
    ACTIONS["adjust_presentation"]: "negative_feedback_share",
    ACTIONS["continue_segment"]: "positive_feedback_share",
}


def action_priority(action: str) -> str:
    if action == NO_ACTION:
        return "Monitor only"
    if action in (
        ACTIONS["check_audio"],
        ACTIONS["check_video"],
        ACTIONS["check_connection"],
        ACTIONS["check_diagnostics"],
        ACTIONS["review_audience"],
    ):
        return "Check now"
    if action == ACTIONS["bookmark_highlight"]:
        return "Review later"
    return "Consider next segment"


class RecommendationHistory:
    def __init__(self, data: DashboardData) -> None:
        self.chat = {row["window_start"]: row for row in data.chat}
        self.audience = defaultdict(list)
        for row in data.audience:
            self.audience[row["window_start"]].append(row)
        self.gaps = data.gaps

    def gap_between(self, start: datetime, end: datetime, kind: str) -> bool:
        transports = {"HELIX"} if kind == "audience" else {"HELIX", "EVENTSUB"}
        return any(
            gap["transport"] in transports
            and gap["gap_start"] < end
            and (gap["gap_end"] is None or gap["gap_end"] > start)
            for gap in self.gaps
        )

    def same_stream(self, start: datetime, end: datetime, kind: str) -> bool:
        if start >= end or self.gap_between(start, end, kind):
            return False

        session = None
        cursor = start
        while cursor < end:
            rows = self.audience.get(cursor, [])
            if len(rows) != 1:
                return False
            row = rows[0]
            stream_start = row.get("stream_started_at")
            if row["status"] != "ONLINE" or stream_start is None:
                return False
            if session is None:
                session = stream_start
            elif session != stream_start:
                return False
            cursor += MINUTE
        return True

    def group_actions(self, groups: list[dict[str, Any]]) -> list[list[dict[str, Any]]]:
        episodes = defaultdict(list)
        for group in sorted(groups, key=lambda row: row["window_start"]):
            insight = group["insight"]
            key = (group["window_kind"], insight["suggested_action"], insight["prompt_version"])
            clusters = episodes[key]
            if clusters:
                last = clusters[-1][-1]
                if group["window_start"] - last["window_start"] <= 5 * MINUTE and self.same_stream(
                    last["window_start"],
                    group["window_end"],
                    group["window_kind"],
                ):
                    clusters[-1].append(group)
                    continue
            clusters.append([group])

        result = [episode for clusters in episodes.values() for episode in clusters]
        priorities = {"Check now": 3, "Review later": 2, "Consider next segment": 1}
        return sorted(
            result,
            key=lambda episode: (
                priorities.get(action_priority(episode[-1]["insight"]["suggested_action"]), 0),
                episode[-1]["window_start"],
            ),
            reverse=True,
        )

    def highlights(self, groups: list[dict[str, Any]]) -> list[dict[str, Any]]:
        candidates = []
        for group in sorted(groups, key=lambda row: row["window_start"]):
            ratio = highlight_ratio(group["anomalies"])
            if ratio is None:
                continue
            reaction = next(row for row in group["anomalies"] if row["metric"] == "reaction_share")
            volume = next(row for row in group["anomalies"] if row["metric"] == "message_count")
            candidate = {
                "start": group["window_start"],
                "end": group["window_end"],
                "peak_start": group["window_start"],
                "ratio": ratio,
                "reaction_share": reaction["observed_value"],
                "reaction_baseline": reaction["baseline_value"],
                "peak_messages": volume["observed_value"],
                "windows": 1,
            }
            if candidates:
                previous = candidates[-1]
                if candidate["start"] <= previous["end"] + 2 * MINUTE and self.same_stream(
                    previous["end"] - MINUTE, candidate["end"], "chat"
                ):
                    previous["end"] = candidate["end"]
                    previous["windows"] += 1
                    if candidate["ratio"] > previous["ratio"]:
                        for key in (
                            "peak_start",
                            "ratio",
                            "reaction_share",
                            "reaction_baseline",
                            "peak_messages",
                        ):
                            previous[key] = candidate[key]
                    continue
            candidates.append(candidate)
        return sorted(candidates, key=lambda row: row["ratio"], reverse=True)

    def follow_up(self, group: dict[str, Any]) -> dict[str, Any] | None:
        insight = group["insight"]
        metric = FOLLOW_UP_METRICS.get(insight["suggested_action"])
        if metric is None:
            return None

        evidence = next(
            (row for row in group["anomalies"] if row["metric"] == metric),
            None,
        )
        if evidence is None:
            return None

        generated = insight["generated_at"]
        start = generated.replace(second=0, microsecond=0)
        if start < generated:
            start += MINUTE
        start = max(start, group["window_end"])
        end = start + FOLLOW_UP_MINUTES * MINUTE

        unavailable = {
            "status": "Insufficient finalized data or stream continuity",
            "metric": metric,
            "start": start,
            "end": end,
        }
        if not self.same_stream(group["window_start"], end, group["window_kind"]):
            return unavailable

        minutes = [start + index * MINUTE for index in range(FOLLOW_UP_MINUTES)]
        if metric == "viewer_avg":
            rows = [self.audience[minute][0] for minute in minutes]
            if any(row["viewer_avg"] is None for row in rows):
                return unavailable
            weight = sum(row["viewer_sample_count"] for row in rows)
            total = sum(row["viewer_avg"] * row["viewer_sample_count"] for row in rows)
        else:
            rows = [self.chat.get(minute) for minute in minutes]
            if any(row is None for row in rows):
                return unavailable
            field = metric.removesuffix("_share") + "_count"
            weight = sum(row["message_count"] for row in rows)
            total = sum(row[field] for row in rows)

        if weight <= 0:
            return unavailable

        observed = total / weight
        initial = evidence["observed_value"]
        baseline = evidence["baseline_value"]
        sign = 1 if evidence["direction"] == "INCREASE" else -1
        original_distance = sign * (initial - baseline)
        if original_distance <= 0:
            return unavailable
        distance = sign * (observed - baseline)
        tolerance = original_distance * 0.25

        if distance < -tolerance:
            status = "Reversed relative to baseline"
        elif abs(distance) <= tolerance:
            status = "Near baseline"
        elif distance <= original_distance * 0.75:
            status = "Weaker signal"
        elif distance >= original_distance * 1.25:
            status = "Stronger signal"
        else:
            status = "Persistent signal"

        return {
            "status": status,
            "metric": metric,
            "initial": initial,
            "observed": observed,
            "baseline": baseline,
            "start": start,
            "end": end,
        }
