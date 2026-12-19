from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

from pymongo.database import Database

from src.insights.detector import DETECTOR_VERSIONS
from src.insights.schema import (
    ANOMALIES_COLLECTION,
    INSIGHTS_COLLECTION,
    WORK_ITEMS_COLLECTION,
)
from src.serving.schema import (
    AUDIENCE_COLLECTION,
    CHAT_COLLECTION,
    HEALTH_COLLECTION,
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

MAX_QUERY_DAYS = 7
MAX_QUERY_ROWS = 25000
QUERY_TIMEOUT_MS = 5000

CHAT_PROJECTION = {
    "_id": 0,
    "window_start": 1,
    "window_end": 1,
    "message_count": 1,
    "classified_count": 1,
    "classification_coverage": 1,
    "farewell_count": 1,
    "farewell_evaluated_count": 1,
    **{field: 1 for field in INTENT_COUNT_FIELDS},
    **{field: 1 for field in TECHNICAL_COUNT_FIELDS},
}

AUDIENCE_PROJECTION = {
    "_id": 0,
    "window_start": 1,
    "window_end": 1,
    "snapshot_count": 1,
    "viewer_sample_count": 1,
    "viewer_avg": 1,
    "viewer_min": 1,
    "viewer_max": 1,
    "viewer_latest": 1,
    "first_observed_at": 1,
    "last_observed_at": 1,
    "stream_started_at": 1,
    "status": 1,
    "category_id": 1,
}

HEALTH_PROJECTION = {
    "_id": 0,
    "transport": 1,
    "status": 1,
    "reason": 1,
    "gap_start": 1,
    "gap_end": 1,
}

ANOMALY_PROJECTION = {
    "_id": 0,
    "metric": 1,
    "direction": 1,
    "observed_value": 1,
    "baseline_value": 1,
    "deviation": 1,
    "threshold": 1,
    "score": 1,
    "baseline_size": 1,
    "sample_size": 1,
}

INSIGHT_PROJECTION = {
    "_id": 0,
    "summary": 1,
    "suggested_action": 1,
    "generated_at": 1,
    "model": 1,
    "prompt_version": 1,
}


class DashboardQueryError(RuntimeError):
    pass


@dataclass(frozen=True)
class DashboardScope:
    channel_id: str
    start: datetime
    end: datetime

    def __post_init__(self) -> None:
        if not self.channel_id.isascii() or not self.channel_id.isdecimal():
            raise ValueError("Invalid channel identifier.")

        if self.start.utcoffset() is None or self.end.utcoffset() is None:
            raise ValueError("Timezone-aware timestamps are required.")

        start = self.start.astimezone(UTC)
        end = self.end.astimezone(UTC)

        if start >= end:
            raise ValueError("Invalid dashboard time range.")

        if end - start > timedelta(days=MAX_QUERY_DAYS):
            raise ValueError("Dashboard time range exceeds seven days.")

        if start.second or start.microsecond or end.second or end.microsecond:
            raise ValueError("Dashboard boundaries must align to minutes.")

        object.__setattr__(self, "start", start)
        object.__setattr__(self, "end", end)


@dataclass(frozen=True)
class DashboardData:
    chat: list[dict[str, Any]]
    audience: list[dict[str, Any]]
    gaps: list[dict[str, Any]]
    intelligence: list[dict[str, Any]]


def build_window_filter(
    scope: DashboardScope,
) -> dict[str, Any]:
    return {
        "source": "twitch",
        "channel_id": scope.channel_id,
        "window_start": {
            "$gte": scope.start,
            "$lt": scope.end,
        },
        "window_end": {
            "$lte": scope.end,
        },
    }


def build_health_filter(
    scope: DashboardScope,
) -> dict[str, Any]:
    return {
        "source": "twitch",
        "channel_id": {
            "$in": [scope.channel_id, None],
        },
        "gap_start": {
            "$lt": scope.end,
        },
        "$or": [
            {"gap_end": None},
            {
                "gap_end": {
                    "$gt": scope.start,
                },
            },
        ],
    }


def build_intelligence_pipeline(
    scope: DashboardScope,
) -> list[dict[str, Any]]:
    return [
        {
            "$match": {
                **build_window_filter(scope),
                "detector_version": {"$in": list(DETECTOR_VERSIONS)},
                "window_kind": {
                    "$in": ["chat", "audience"],
                },
                "$or": [
                    {
                        "status": {
                            "$in": [
                                "PENDING",
                                "COMPLETED",
                                "FAILED",
                            ],
                        },
                    },
                    {
                        "status": "SUPPRESSED",
                        "last_error": "EPISODE_CONTINUATION",
                    },
                ],
                "anomaly_ids.0": {
                    "$exists": True,
                },
            },
        },
        {
            "$sort": {
                "window_start": 1,
                "window_kind": 1,
                "_id": 1,
            },
        },
        {
            "$limit": MAX_QUERY_ROWS + 1,
        },
        {
            "$lookup": {
                "from": ANOMALIES_COLLECTION,
                "localField": "anomaly_ids",
                "foreignField": "anomaly_id",
                "pipeline": [
                    {"$sort": {"metric": 1}},
                    {"$project": ANOMALY_PROJECTION},
                ],
                "as": "anomalies",
            },
        },
        {
            "$lookup": {
                "from": INSIGHTS_COLLECTION,
                "localField": "insight_id",
                "foreignField": "insight_id",
                "pipeline": [
                    {"$project": INSIGHT_PROJECTION},
                ],
                "as": "_insights",
            },
        },
        {
            "$project": {
                "_id": 0,
                "window_start": 1,
                "window_end": 1,
                "window_kind": 1,
                "status": 1,
                "last_error": 1,
                "anomalies": 1,
                "insight": {
                    "$cond": [
                        {
                            "$eq": [
                                "$status",
                                "COMPLETED",
                            ],
                        },
                        {
                            "$ifNull": [
                                {
                                    "$arrayElemAt": [
                                        "$_insights",
                                        0,
                                    ],
                                },
                                None,
                            ],
                        },
                        None,
                    ],
                },
            },
        },
    ]


def enforce_row_limit(
    records: list[dict[str, Any]],
) -> list[dict[str, Any]]:
    if len(records) > MAX_QUERY_ROWS:
        raise DashboardQueryError(
            "Query row limit exceeded. Select a shorter time range.",
        )

    return records


class DashboardRepository:
    def __init__(
        self,
        database: Database[dict[str, Any]],
    ) -> None:
        self._database = database

    def _find(
        self,
        collection_name: str,
        query: dict[str, Any],
        projection: dict[str, int],
        sort_field: str,
    ) -> list[dict[str, Any]]:
        records = list(
            self._database[collection_name]
            .find(query, projection)
            .sort(sort_field, 1)
            .limit(MAX_QUERY_ROWS + 1)
            .max_time_ms(QUERY_TIMEOUT_MS)
        )

        return enforce_row_limit(records)

    def load_chat(
        self,
        scope: DashboardScope,
    ) -> list[dict[str, Any]]:
        return self._find(
            CHAT_COLLECTION,
            build_window_filter(scope),
            CHAT_PROJECTION,
            "window_start",
        )

    def load_audience(
        self,
        scope: DashboardScope,
    ) -> list[dict[str, Any]]:
        return self._find(
            AUDIENCE_COLLECTION,
            build_window_filter(scope),
            AUDIENCE_PROJECTION,
            "window_start",
        )

    def load_health(
        self,
        scope: DashboardScope,
    ) -> list[dict[str, Any]]:
        return self._find(
            HEALTH_COLLECTION,
            build_health_filter(scope),
            HEALTH_PROJECTION,
            "gap_start",
        )

    def load_intelligence(
        self,
        scope: DashboardScope,
    ) -> list[dict[str, Any]]:
        records = list(
            self._database[WORK_ITEMS_COLLECTION].aggregate(
                build_intelligence_pipeline(scope),
                maxTimeMS=QUERY_TIMEOUT_MS,
            ),
        )

        return enforce_row_limit(records)

    def load(
        self,
        scope: DashboardScope,
    ) -> DashboardData:
        return DashboardData(
            chat=self.load_chat(scope),
            audience=self.load_audience(scope),
            gaps=self.load_health(scope),
            intelligence=self.load_intelligence(scope),
        )
