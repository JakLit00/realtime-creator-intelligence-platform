from datetime import UTC, datetime, timedelta
from http.client import HTTPException
from typing import Any

from pymongo.database import Database

from src.insights.detector import DETECTOR_VERSIONS
from src.insights.insight_service import InsightService
from src.insights.llm import InsightGenerationError
from src.insights.repository import (
    WINDOW_COLLECTIONS,
    InsightsRepository,
)
from src.insights.schema import WORK_ITEMS_COLLECTION
from src.insights.storage import (
    InsightsStore,
    build_anomaly_documents,
)
from src.insights.work_items import anomaly_documents_match

MAX_ATTEMPTS = 4
RETRY_DELAYS_SECONDS = (30, 120, 300)


def build_failure_update(
    attempt_count: int,
    error_type: str,
    now: datetime,
    *,
    retryable: bool = True,
) -> dict[str, Any]:
    if attempt_count < 1:
        raise ValueError("Invalid attempt count.")

    exhausted = not retryable or attempt_count >= MAX_ATTEMPTS

    next_attempt_at = (
        None
        if exhausted
        else now
        + timedelta(
            seconds=RETRY_DELAYS_SECONDS[attempt_count - 1],
        )
    )

    return {
        "status": "FAILED" if exhausted else "PENDING",
        "attempt_count": attempt_count,
        "next_attempt_at": next_attempt_at,
        "last_error": error_type,
        "updated_at": now,
    }


class InsightQueueWorker:
    def __init__(
        self,
        database: Database[dict[str, Any]],
    ) -> None:
        self._database = database
        self._collection = database[WORK_ITEMS_COLLECTION]
        self._repository = InsightsRepository(database)
        self._anomalies = InsightsStore(database)
        self._service = InsightService(database)

    def _still_valid(
        self,
        job: dict[str, Any],
    ) -> bool:
        kind = job["window_kind"]

        query = {
            "source": job["source"],
            "channel_id": job["channel_id"],
            "window_start": job["window_start"],
            "window_end": job["window_end"],
        }

        if kind == "audience":
            query["stream_id"] = job["stream_id"]

        current = self._database[WINDOW_COLLECTIONS[kind]].find_one(query)

        if current is None:
            return False

        evaluation = self._repository.evaluate(
            kind,
            current,
            detector_version=job["detector_version"],
        )

        if evaluation.status != "EVALUATED":
            return False

        expected = build_anomaly_documents(
            kind,
            current,
            evaluation,
            detector_version=job["detector_version"],
        )

        persisted = self._anomalies.load_group(
            job["group_id"],
        )

        if not expected:
            return False

        if not anomaly_documents_match(
            expected,
            persisted,
        ):
            return False

        anomaly_ids = sorted(document["anomaly_id"] for document in persisted)

        return anomaly_ids == job["anomaly_ids"]

    def _update_job(
        self,
        job: dict[str, Any],
        fields: dict[str, Any],
    ) -> None:
        result = self._collection.update_one(
            {
                "group_id": job["group_id"],
                "status": "PENDING",
                "attempt_count": job["attempt_count"],
            },
            {
                "$set": fields,
            },
        )

        if not result.acknowledged or result.matched_count != 1:
            raise RuntimeError("Work item state update failed.")

    def _suppress(
        self,
        job: dict[str, Any],
        *,
        attempt_count: int,
    ) -> str:
        self._update_job(
            job,
            {
                "status": "SUPPRESSED",
                "attempt_count": attempt_count,
                "next_attempt_at": None,
                "last_error": "SOURCE_DATA_CHANGED",
                "updated_at": datetime.now(UTC),
            },
        )

        return "SUPPRESSED"

    def process_next(
        self,
        source: str,
        *,
        channel_id: str | None = None,
    ) -> str | None:
        if source not in {"twitch", "synthetic"}:
            raise ValueError("Invalid source.")

        query: dict[str, Any] = {
            "source": source,
            "detector_version": {"$in": list(DETECTOR_VERSIONS)},
            "status": "PENDING",
            "next_attempt_at": {
                "$lte": datetime.now(UTC),
            },
        }

        if channel_id is not None:
            query["channel_id"] = channel_id

        job = self._collection.find_one(
            query,
            sort=[
                ("next_attempt_at", 1),
                ("window_start", 1),
            ],
        )

        if job is None:
            return None

        if not self._still_valid(job):
            return self._suppress(
                job,
                attempt_count=job["attempt_count"],
            )

        attempt_count = job["attempt_count"] + 1

        try:
            insight = self._service.generate_or_load(
                job["group_id"],
            )

        except (
            InsightGenerationError,
            OSError,
            HTTPException,
            ValueError,
        ) as error:
            fields = build_failure_update(
                attempt_count,
                error.code if isinstance(error, InsightGenerationError) else type(error).__name__,
                datetime.now(UTC),
                retryable=(
                    error.retryable
                    if isinstance(error, InsightGenerationError)
                    else not isinstance(error, ValueError)
                ),
            )

            self._update_job(
                job,
                fields,
            )

            return fields["status"]

        if insight["anomaly_ids"] != job["anomaly_ids"] or not self._still_valid(job):
            return self._suppress(
                job,
                attempt_count=attempt_count,
            )

        self._update_job(
            job,
            {
                "status": "COMPLETED",
                "attempt_count": attempt_count,
                "insight_id": insight["insight_id"],
                "next_attempt_at": None,
                "last_error": None,
                "updated_at": datetime.now(UTC),
            },
        )

        return "COMPLETED"
