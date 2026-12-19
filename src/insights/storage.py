import json
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from typing import Any

from pymongo import UpdateOne
from pymongo.database import Database

from src.insights.detector import DETECTOR_VERSION, DETECTOR_VERSIONS
from src.insights.features import (
    WindowEvaluation,
    WindowKind,
)
from src.insights.schema import ANOMALIES_COLLECTION
from src.serving.schema import SCHEMA_VERSION


def stable_identifier(
    *parts: str | None,
) -> str:
    payload = json.dumps(
        parts,
        ensure_ascii=True,
        separators=(",", ":"),
    )

    return sha256(
        payload.encode("utf-8"),
    ).hexdigest()


def require_utc(value: datetime) -> datetime:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timezone-aware datetime required.")

    return value.astimezone(UTC)


def build_group_identity(
    kind: WindowKind,
    current: Mapping[str, Any],
    *,
    detector_version: str = DETECTOR_VERSION,
) -> dict[str, Any]:
    if detector_version not in DETECTOR_VERSIONS:
        raise ValueError("Unsupported detector version.")

    window_start = require_utc(
        current["window_start"],
    )

    window_end = require_utc(
        current["window_end"],
    )

    if window_end - window_start != timedelta(minutes=1):
        raise ValueError("Invalid anomaly window.")

    if window_start.second != 0 or window_start.microsecond != 0:
        raise ValueError("Misaligned anomaly window.")

    stream_id = current["stream_id"] if kind == "audience" else None

    group_id = stable_identifier(
        "anomaly-group",
        detector_version,
        current["source"],
        current["channel_id"],
        kind,
        stream_id,
        window_start.isoformat(),
    )

    return {
        "schema_version": SCHEMA_VERSION,
        "group_id": group_id,
        "source": current["source"],
        "channel_id": current["channel_id"],
        "stream_id": stream_id,
        "window_kind": kind,
        "window_start": window_start,
        "window_end": window_end,
        "detector_version": detector_version,
    }


def build_anomaly_documents(
    kind: WindowKind,
    current: Mapping[str, Any],
    evaluation: WindowEvaluation,
    *,
    detected_at: datetime | None = None,
    detector_version: str = DETECTOR_VERSION,
) -> list[dict[str, Any]]:
    if evaluation.status != "EVALUATED":
        return []

    identity = build_group_identity(
        kind,
        current,
        detector_version=detector_version,
    )

    detected_at = require_utc(
        detected_at or datetime.now(UTC),
    )

    documents = []

    for metric, result in sorted(
        evaluation.results.items(),
    ):
        if result.status != "ANOMALY":
            continue

        anomaly = result.anomaly

        if anomaly is None:
            raise ValueError("Missing anomaly result.")

        if anomaly.metric != metric or anomaly.window_start != identity["window_start"]:
            raise ValueError("Anomaly identity mismatch.")

        document = {
            **identity,
            "anomaly_id": stable_identifier(
                "anomaly",
                identity["group_id"],
                metric,
            ),
            "metric": metric,
            "direction": anomaly.direction,
            "observed_value": anomaly.observed_value,
            "baseline_value": anomaly.baseline_value,
            "deviation": anomaly.deviation,
            "threshold": anomaly.threshold,
            "score": anomaly.score,
            "baseline_size": anomaly.baseline_size,
            "sample_size": anomaly.sample_size,
            "detected_at": detected_at,
        }

        documents.append(document)

    return documents


class InsightsStore:
    def __init__(
        self,
        database: Database[dict[str, Any]],
    ) -> None:
        self._database = database

    def load_group(
        self,
        group_id: str,
    ) -> list[dict[str, Any]]:
        return list(
            self._database[ANOMALIES_COLLECTION].find({"group_id": group_id}).sort("metric", 1)
        )

    def persist_evaluation(
        self,
        kind: WindowKind,
        current: Mapping[str, Any],
        evaluation: WindowEvaluation,
    ) -> list[dict[str, Any]]:
        documents = build_anomaly_documents(
            kind,
            current,
            evaluation,
        )

        if not documents:
            return []

        operations = [
            UpdateOne(
                {
                    "anomaly_id": document["anomaly_id"],
                },
                {
                    "$setOnInsert": document,
                },
                upsert=True,
            )
            for document in documents
        ]

        result = self._database[ANOMALIES_COLLECTION].bulk_write(
            operations,
            ordered=True,
        )

        if not result.acknowledged:
            raise RuntimeError(
                "Unacknowledged anomaly persistence.",
            )

        return self.load_group(
            documents[0]["group_id"],
        )
