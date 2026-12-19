from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from typing import Any

from pymongo.database import Database

from src.insights.context import load_recent_context
from src.insights.detector import DETECTOR_VERSIONS
from src.insights.features import WindowKind
from src.insights.repository import (
    WINDOW_COLLECTIONS,
    InsightsRepository,
)
from src.insights.schema import WORK_ITEMS_COLLECTION
from src.insights.signals import (
    AUDIENCE_ESCALATION_CHANGE,
    MIN_AUDIENCE_DROP,
    audience_decline,
    highlight_ratio,
    sustained_audience_decline,
    technical_report_counts,
)
from src.insights.storage import (
    InsightsStore,
    build_anomaly_documents,
    build_group_identity,
)


def build_unprocessed_pipeline(
    kind: WindowKind,
    source: str,
    *,
    limit: int = 100,
    channel_id: str | None = None,
) -> list[dict[str, Any]]:
    if source not in {"twitch", "synthetic"}:
        raise ValueError("Invalid source.")

    if not 1 <= limit <= 1000:
        raise ValueError("Invalid batch limit.")

    source_filter: dict[str, Any] = {
        "source": source,
    }

    if channel_id is not None:
        source_filter["channel_id"] = channel_id

    variables = {
        "channel_id": "$channel_id",
        "window_start": "$window_start",
    }

    comparisons = [
        {"$eq": ["$channel_id", "$$channel_id"]},
        {"$eq": ["$window_start", "$$window_start"]},
    ]

    job_filter: dict[str, Any] = {
        "source": source,
        "detector_version": {"$in": list(DETECTOR_VERSIONS)},
        "window_kind": kind,
    }

    if kind == "audience":
        variables["stream_id"] = "$stream_id"

        comparisons.append(
            {"$eq": ["$stream_id", "$$stream_id"]},
        )
    else:
        job_filter["stream_id"] = None

    job_filter["$expr"] = {
        "$and": comparisons,
    }

    return [
        {"$match": source_filter},
        {
            "$lookup": {
                "from": WORK_ITEMS_COLLECTION,
                "let": variables,
                "pipeline": [
                    {"$match": job_filter},
                    {"$limit": 1},
                    {"$project": {"_id": 1}},
                ],
                "as": "_existing_work",
            },
        },
        {
            "$match": {
                "_existing_work.0": {
                    "$exists": False,
                },
            },
        },
        {
            "$sort": {
                "window_start": 1,
                "channel_id": 1,
                "_id": 1,
            },
        },
        {"$limit": limit},
        {"$unset": "_existing_work"},
    ]


def anomaly_documents_match(
    expected: list[dict[str, Any]],
    persisted: list[dict[str, Any]],
) -> bool:
    def normalize(
        documents: list[dict[str, Any]],
    ) -> list[dict[str, Any]]:
        return sorted(
            [
                {key: value for key, value in document.items() if key not in {"_id", "detected_at"}}
                for document in documents
            ],
            key=lambda document: document["anomaly_id"],
        )

    return normalize(expected) == normalize(persisted)


class WorkItemStore:
    def __init__(
        self,
        database: Database[dict[str, Any]],
    ) -> None:
        self._database = database
        self._collection = database[WORK_ITEMS_COLLECTION]
        self._repository = InsightsRepository(database)
        self._anomalies = InsightsStore(database)

    def find_unprocessed(
        self,
        kind: WindowKind,
        source: str,
        *,
        limit: int = 100,
        channel_id: str | None = None,
    ) -> list[dict[str, Any]]:
        pipeline = build_unprocessed_pipeline(
            kind,
            source,
            limit=limit,
            channel_id=channel_id,
        )

        return list(
            self._database[WINDOW_COLLECTIONS[kind]].aggregate(
                pipeline,
            ),
        )

    def _is_episode_continuation(
        self,
        identity: Mapping[str, Any],
        anomalies: list[dict[str, Any]],
    ) -> bool:
        previous = self._collection.find_one(
            {
                "source": identity["source"],
                "channel_id": identity["channel_id"],
                "stream_id": identity["stream_id"],
                "window_kind": identity["window_kind"],
                "detector_version": identity["detector_version"],
                "window_start": (identity["window_start"] - timedelta(minutes=1)),
                "evaluation_status": "EVALUATED",
                "$or": [
                    {"status": {"$in": ["PENDING", "COMPLETED"]}},
                    {
                        "status": "SUPPRESSED",
                        "last_error": "EPISODE_CONTINUATION",
                    },
                ],
            },
        )

        if previous is None:
            return False

        previous_anomalies = self._anomalies.load_group(
            previous["group_id"],
        )

        previous_signals = {
            (anomaly["metric"], anomaly["direction"]) for anomaly in previous_anomalies
        }

        current_signals = {(anomaly["metric"], anomaly["direction"]) for anomaly in anomalies}

        if not current_signals or not current_signals.issubset(previous_signals):
            return False

        if highlight_ratio(anomalies) is not None and highlight_ratio(previous_anomalies) is None:
            return False

        current_reports = technical_report_counts(anomalies)
        previous_reports = technical_report_counts(previous_anomalies)
        for metric, count in current_reports.items():
            previous_count = previous_reports.get(metric, 0)
            if count >= max(previous_count * 2, previous_count + 5):
                return False

        decline = audience_decline(anomalies)
        previous_decline = audience_decline(previous_anomalies)
        if decline is not None and previous_decline is not None:
            if (
                decline >= MIN_AUDIENCE_DROP
                and decline - previous_decline >= AUDIENCE_ESCALATION_CHANGE
            ):
                return False

            if decline >= MIN_AUDIENCE_DROP and previous.get("status") == "SUPPRESSED":
                context = load_recent_context(self._database, identity)
                if sustained_audience_decline(anomalies, context, newly_sustained=True):
                    return False

        return True

    def process_window(
        self,
        kind: WindowKind,
        current: Mapping[str, Any],
    ) -> dict[str, Any]:
        identity = build_group_identity(
            kind,
            current,
        )

        query = {
            "group_id": identity["group_id"],
        }

        existing = self._collection.find_one(
            {
                **{
                    field: identity[field]
                    for field in (
                        "source",
                        "channel_id",
                        "stream_id",
                        "window_kind",
                        "window_start",
                    )
                },
                "detector_version": {"$in": list(DETECTOR_VERSIONS)},
            },
        )
        if existing is not None:
            return existing

        evaluation = self._repository.evaluate(
            kind,
            current,
        )

        expected = build_anomaly_documents(
            kind,
            current,
            evaluation,
        )

        persisted = self._anomalies.persist_evaluation(
            kind,
            current,
            evaluation,
        )

        anomaly_ids = sorted(document["anomaly_id"] for document in persisted)

        last_error = None

        if evaluation.status != "EVALUATED":
            status = "SUPPRESSED"
        elif not anomaly_documents_match(expected, persisted):
            status = "SUPPRESSED"
            last_error = "ANOMALY_GROUP_CHANGED"
        elif anomaly_ids:
            if self._is_episode_continuation(identity, persisted):
                status = "SUPPRESSED"
                last_error = "EPISODE_CONTINUATION"
            else:
                status = "PENDING"
        else:
            status = "NO_ANOMALY"

        now = datetime.now(UTC)

        document = {
            **identity,
            "status": status,
            "evaluation_status": evaluation.status,
            "anomaly_ids": anomaly_ids,
            "insight_id": None,
            "attempt_count": 0,
            "next_attempt_at": (now if status == "PENDING" else None),
            "last_error": last_error,
            "created_at": now,
            "updated_at": now,
        }

        result = self._collection.update_one(
            query,
            {"$setOnInsert": document},
            upsert=True,
        )

        if not result.acknowledged:
            raise RuntimeError("Unacknowledged work item persistence.")

        saved = self._collection.find_one(query)

        if saved is None:
            raise RuntimeError("Persisted work item not found.")

        return saved
