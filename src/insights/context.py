from collections.abc import Mapping, Sequence
from datetime import timedelta
from typing import Any

from pymongo.database import Database

from src.insights.features import overlaps_source_gap
from src.serving.schema import (
    AUDIENCE_COLLECTION,
    CHAT_COLLECTION,
    HEALTH_COLLECTION,
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

CONTEXT_MINUTES = 5


def build_recent_context(
    identity: Mapping[str, Any],
    chat_windows: Sequence[Mapping[str, Any]],
    audience_windows: Sequence[Mapping[str, Any]],
    gaps: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    end = identity["window_end"]
    start = end - timedelta(minutes=CONTEXT_MINUTES)

    def in_scope(row: Mapping[str, Any]) -> bool:
        return (
            row["source"] == identity["source"]
            and row["channel_id"] == identity["channel_id"]
            and row["window_start"] >= start
            and row["window_end"] <= end
        )

    chat = sorted(
        (row for row in chat_windows if in_scope(row)),
        key=lambda row: row["window_start"],
    )

    audience = sorted(
        (row for row in audience_windows if in_scope(row)),
        key=lambda row: (
            row["window_start"],
            row.get("last_observed_at", row["window_end"]),
        ),
    )

    if identity["window_kind"] == "audience":
        stream_id = identity["stream_id"]
    elif audience and audience[-1]["status"] == "ONLINE":
        stream_id = audience[-1]["stream_id"]
    else:
        stream_id = None

    audience = [
        row
        for row in audience
        if stream_id is not None
        and row["stream_id"] == stream_id
        and row["status"] == "ONLINE"
        and row["viewer_avg"] is not None
        and row["viewer_sample_count"] > 0
    ]

    if audience:
        stream_started_at = audience[-1].get("stream_started_at")

        if stream_started_at is not None:
            chat = [row for row in chat if row["window_start"] >= stream_started_at]

    valid_chat = [
        row for row in chat if not any(overlaps_source_gap("chat", row, gap) for gap in gaps)
    ]

    valid_audience = [
        row
        for row in audience
        if not any(overlaps_source_gap("audience", row, gap) for gap in gaps)
    ]

    messages = sum(row["message_count"] for row in valid_chat)

    shares = (
        {
            field.removesuffix("_count") + "_share": round(
                sum(row[field] for row in valid_chat) / messages,
                4,
            )
            for field in (
                *INTENT_COUNT_FIELDS,
                *TECHNICAL_COUNT_FIELDS,
            )
        }
        if messages
        else {}
    )

    viewer_samples = sum(row["viewer_sample_count"] for row in valid_audience)

    viewer_avg = (
        round(
            sum(row["viewer_avg"] * row["viewer_sample_count"] for row in valid_audience)
            / viewer_samples,
            1,
        )
        if viewer_samples
        else None
    )

    viewer_change = (
        round(
            valid_audience[-1]["viewer_avg"] - valid_audience[0]["viewer_avg"],
            1,
        )
        if len(valid_audience) >= 2
        else None
    )

    categories = [
        row["category_id"] for row in valid_audience if row.get("category_id") is not None
    ]

    viewer_tail = []
    by_start = {row["window_start"]: row for row in valid_audience}
    cursor = end - timedelta(minutes=1)
    while cursor in by_start:
        viewer_tail.append(float(by_start[cursor]["viewer_avg"]))
        cursor -= timedelta(minutes=1)
    viewer_tail.reverse()

    technical_counts = {
        field.removesuffix("_count") + "_share": sum(row[field] for row in valid_chat)
        for field in TECHNICAL_COUNT_FIELDS
    }

    return {
        "lookback_minutes": CONTEXT_MINUTES,
        "chat": {
            "available_windows": len(valid_chat),
            "excluded_gap_windows": len(chat) - len(valid_chat),
            "message_count": messages if valid_chat else None,
            "shares": shares,
            "technical_counts": technical_counts,
        },
        "audience": {
            "available_windows": len(valid_audience),
            "excluded_gap_windows": (len(audience) - len(valid_audience)),
            "viewer_sample_count": viewer_samples,
            "viewer_avg": viewer_avg,
            "viewer_change": viewer_change,
            "viewer_tail": viewer_tail,
            "category_change_observed": (
                len(set(categories)) > 1 if len(categories) >= 2 else None
            ),
        },
    }


def load_recent_context(
    database: Database[dict[str, Any]],
    identity: Mapping[str, Any],
) -> dict[str, Any]:
    end = identity["window_end"]
    start = end - timedelta(minutes=CONTEXT_MINUTES)

    query = {
        "source": identity["source"],
        "channel_id": identity["channel_id"],
        "window_start": {
            "$gte": start,
            "$lt": end,
        },
        "window_end": {
            "$lte": end,
        },
    }

    chat = list(database[CHAT_COLLECTION].find(query))
    audience = list(database[AUDIENCE_COLLECTION].find(query))

    gaps = list(
        database[HEALTH_COLLECTION].find(
            {
                "source": identity["source"],
                "channel_id": {
                    "$in": [None, identity["channel_id"]],
                },
                "gap_start": {"$lt": end},
                "$or": [
                    {"gap_end": None},
                    {"gap_end": {"$gt": start}},
                ],
            },
        )
    )

    return build_recent_context(
        identity,
        chat,
        audience,
        gaps,
    )
