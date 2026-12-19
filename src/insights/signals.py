from collections.abc import Mapping, Sequence
from typing import Any

MIN_HIGHLIGHT_MESSAGES = 50
MIN_HIGHLIGHT_VOLUME_RATIO = 2.0
MIN_HIGHLIGHT_REACTION_CHANGE = 0.10
MIN_AUDIENCE_DROP = 0.10
AUDIENCE_ESCALATION_CHANGE = 0.20
SUSTAINED_WINDOWS = 3


def highlight_ratio(evidence: Sequence[Mapping[str, Any]]) -> float | None:
    increases = {row["metric"]: row for row in evidence if row["direction"] == "INCREASE"}
    volume = increases.get("message_count")
    reaction = increases.get("reaction_share")
    if volume is None or reaction is None:
        return None

    observed = volume["observed_value"]
    baseline = volume["baseline_value"]
    if observed < MIN_HIGHLIGHT_MESSAGES or baseline <= 0:
        return None

    ratio = observed / baseline
    reaction_change = reaction["observed_value"] - reaction["baseline_value"]
    if ratio < MIN_HIGHLIGHT_VOLUME_RATIO or reaction_change < MIN_HIGHLIGHT_REACTION_CHANGE:
        return None

    return ratio


def audience_decline(evidence: Sequence[Mapping[str, Any]]) -> float | None:
    for row in evidence:
        if row["metric"] != "viewer_avg" or row["direction"] != "DECREASE":
            continue
        baseline = row.get("baseline_value")
        observed = row.get("observed_value")
        if baseline is not None and observed is not None and baseline > 0:
            return (baseline - observed) / baseline
    return None


def sustained_audience_decline(
    evidence: Sequence[Mapping[str, Any]],
    context: Mapping[str, Any],
    *,
    newly_sustained: bool = False,
) -> bool:
    decline = audience_decline(evidence)
    if decline is None or decline < MIN_AUDIENCE_DROP:
        return False

    baseline = next(
        row["baseline_value"]
        for row in evidence
        if row["metric"] == "viewer_avg" and row["direction"] == "DECREASE"
    )
    values = context.get("audience", {}).get("viewer_tail", [])
    cutoff = baseline * (1 - MIN_AUDIENCE_DROP)
    if len(values) < SUSTAINED_WINDOWS:
        return False

    if not all(value <= cutoff for value in values[-SUSTAINED_WINDOWS:]):
        return False

    if newly_sustained and len(values) > SUSTAINED_WINDOWS:
        return values[-SUSTAINED_WINDOWS - 1] > cutoff

    return True


def technical_report_counts(
    evidence: Sequence[Mapping[str, Any]],
) -> dict[str, int]:
    return {
        row["metric"]: round(row["observed_value"] * row["sample_size"])
        for row in evidence
        if row["metric"]
        in {
            "technical_audio_share",
            "technical_video_share",
            "technical_connection_share",
        }
        and row["direction"] == "INCREASE"
        and row.get("sample_size") is not None
        and round(row["observed_value"] * row["sample_size"]) >= 3
    }
