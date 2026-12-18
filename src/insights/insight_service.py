from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from pymongo.database import Database

from src.insights.context import load_recent_context
from src.insights.llm import (
    DEFAULT_MODEL,
    PROMPT_VERSION,
    build_factual_summary,
    generate_insight,
)
from src.insights.metrics import (
    INSIGHT_CACHE_HITS,
    observe_generation,
)
from src.insights.schema import (
    EVALUATION_FIELDS,
    INSIGHTS_COLLECTION,
)
from src.insights.storage import (
    InsightsStore,
    stable_identifier,
)


def build_insight_identity(
    anomalies: Sequence[Mapping[str, Any]],
) -> dict[str, Any]:
    if not 1 <= len(anomalies) <= 32:
        raise ValueError("Invalid anomaly group size.")

    identity = {field: anomalies[0][field] for field in EVALUATION_FIELDS}

    anomaly_ids: list[str] = []
    metrics: set[str] = set()

    for anomaly in anomalies:
        if any(anomaly[field] != value for field, value in identity.items()):
            raise ValueError("Inconsistent anomaly group.")

        metric = anomaly["metric"]

        if metric in metrics:
            raise ValueError("Duplicate anomaly metric.")

        metrics.add(metric)

        expected_id = stable_identifier(
            "anomaly",
            identity["group_id"],
            metric,
        )

        if anomaly["anomaly_id"] != expected_id:
            raise ValueError("Invalid anomaly identity.")

        anomaly_ids.append(expected_id)

    anomaly_ids.sort()

    insight_id = stable_identifier(
        "generated-insight",
        identity["group_id"],
        DEFAULT_MODEL,
        PROMPT_VERSION,
        *anomaly_ids,
    )

    return {
        **identity,
        "insight_id": insight_id,
        "anomaly_ids": anomaly_ids,
        "model": DEFAULT_MODEL,
        "prompt_version": PROMPT_VERSION,
    }


class InsightService:
    def __init__(
        self,
        database: Database[dict[str, Any]],
    ) -> None:
        self._database = database
        self._store = InsightsStore(database)
        self._collection = database[INSIGHTS_COLLECTION]

    def generate_or_load(
        self,
        group_id: str,
    ) -> dict[str, Any]:
        anomalies = self._store.load_group(group_id)

        identity = build_insight_identity(anomalies)

        query = {
            "insight_id": identity["insight_id"],
        }

        existing = self._collection.find_one(query)

        if existing is not None:
            INSIGHT_CACHE_HITS.inc()
            return existing

        context = load_recent_context(
            self._database,
            identity,
        )

        with observe_generation():
            result = generate_insight(
                DEFAULT_MODEL,
                anomalies,
                context=context,
            )

        summary = build_factual_summary(anomalies)
        suggested_action = result["suggested_action"].strip()

        if not 1 <= len(summary) <= 600:
            raise ValueError("Invalid insight summary length.")

        if not 1 <= len(suggested_action) <= 400:
            raise ValueError("Invalid suggested action length.")

        document = {
            **identity,
            "summary": summary,
            "suggested_action": suggested_action,
            "generated_at": datetime.now(UTC),
        }

        write_result = self._collection.update_one(
            query,
            {"$setOnInsert": document},
            upsert=True,
        )

        if not write_result.acknowledged:
            raise RuntimeError("Unacknowledged insight persistence.")

        persisted = self._collection.find_one(query)

        if persisted is None:
            raise RuntimeError("Persisted insight not found.")

        return persisted
