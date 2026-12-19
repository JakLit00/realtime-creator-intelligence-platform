from collections.abc import Mapping
from datetime import timedelta
from typing import Any

from pymongo.database import Database

from src.insights.detector import DETECTOR_VERSION, LOOKBACK_MINUTES
from src.insights.features import (
    TRANSPORTS,
    WindowEvaluation,
    WindowKind,
    evaluate_window,
)
from src.serving.schema import (
    AUDIENCE_COLLECTION,
    CHAT_COLLECTION,
    HEALTH_COLLECTION,
)

WINDOW_COLLECTIONS = {
    "chat": CHAT_COLLECTION,
    "audience": AUDIENCE_COLLECTION,
}


class InsightsRepository:
    def __init__(
        self,
        database: Database[dict[str, Any]],
    ) -> None:
        self._database = database

    def load_history(
        self,
        kind: WindowKind,
        current: Mapping[str, Any],
    ) -> list[dict[str, Any]]:
        start = current["window_start"]

        query = {
            "source": current["source"],
            "channel_id": current["channel_id"],
            "window_start": {
                "$gte": start
                - timedelta(
                    minutes=LOOKBACK_MINUTES,
                ),
                "$lt": start,
            },
        }

        if kind == "audience":
            query["stream_id"] = current["stream_id"]
            query["status"] = "ONLINE"

        collection = self._database[WINDOW_COLLECTIONS[kind]]

        return list(
            collection.find(query).sort(
                "window_start",
                1,
            )
        )

    def load_relevant_gaps(
        self,
        kind: WindowKind,
        current: Mapping[str, Any],
    ) -> list[dict[str, Any]]:
        cutoff = current["window_start"] - timedelta(
            minutes=LOOKBACK_MINUTES,
        )

        query: dict[str, Any] = {
            "source": current["source"],
            "transport": {
                "$in": list(TRANSPORTS[kind]),
            },
            "channel_id": {
                "$in": [
                    None,
                    current["channel_id"],
                ],
            },
            "gap_start": {
                "$lt": current["window_end"],
            },
            "$or": [
                {"gap_end": {"$gt": cutoff}},
                {"gap_end": None},
            ],
        }

        if kind == "audience":
            query["stream_id"] = {
                "$in": [
                    None,
                    current["stream_id"],
                ],
            }

        return list(
            self._database[HEALTH_COLLECTION].find(
                query,
            )
        )

    def evaluate(
        self,
        kind: WindowKind,
        current: Mapping[str, Any],
        *,
        detector_version: str = DETECTOR_VERSION,
    ) -> WindowEvaluation:
        return evaluate_window(
            kind,
            current,
            self.load_history(kind, current),
            self.load_relevant_gaps(kind, current),
            detector_version=detector_version,
        )
