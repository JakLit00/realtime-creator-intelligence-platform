from collections.abc import Iterator, Mapping, Sequence
from datetime import datetime
from pathlib import Path
from typing import Any
from uuid import uuid4

from pymongo import MongoClient

from src.common.validation import validate_event
from src.ingestion.source_health import utc_timestamp
from src.serving.schema import DATABASE_NAME, HEALTH_COLLECTION

READER_SECRET = Path("/run/secrets/mongo_reader")


def load_previous_gaps(
    secret_path: Path = READER_SECRET,
) -> tuple[dict[str, Any], ...]:
    try:
        password = secret_path.read_text(
            encoding="utf-8-sig",
        ).strip()
    except OSError:
        raise RuntimeError("Source health database credentials unavailable.") from None

    if not password:
        raise RuntimeError("Missing source health database credentials.")

    with MongoClient(
        host="mongodb",
        port=27017,
        username="dashboard_reader",
        password=password,
        authSource=DATABASE_NAME,
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        timeoutMS=10000,
        retryWrites=False,
        maxPoolSize=2,
        tz_aware=True,
    ) as client:
        collection = client[DATABASE_NAME][HEALTH_COLLECTION]

        return tuple(
            collection.find(
                {
                    "source": "twitch",
                    "status": "GAP_OPEN",
                    "gap_end": None,
                    "channel_id": None,
                    "stream_id": None,
                    "transport": {
                        "$in": ["EVENTSUB", "HELIX"],
                    },
                },
                {
                    "_id": 0,
                    "source": 1,
                    "gap_id": 1,
                    "source_session_id": 1,
                    "transport": 1,
                    "reason": 1,
                    "gap_start": 1,
                },
            )
        )


def close_previous_gaps(
    gaps: Sequence[Mapping[str, Any]],
    transport: str,
    recovered_at: datetime,
) -> Iterator[dict[str, Any]]:
    timestamp = utc_timestamp(recovered_at)

    for gap in gaps:
        if gap["transport"] != transport:
            continue

        event = {
            "schema_version": 1,
            "event_id": uuid4().hex,
            "event_type": "source.health",
            "event_time": timestamp,
            "ingested_at": timestamp,
            "source": gap["source"],
            "channel_id": None,
            "stream_id": None,
            "payload": {
                "gap_id": gap["gap_id"],
                "source_session_id": gap["source_session_id"],
                "transport": transport,
                "status": "GAP_CLOSED",
                "reason": gap["reason"],
                "gap_start": utc_timestamp(gap["gap_start"]),
                "gap_end": timestamp,
            },
        }

        validate_event(
            event,
            expected_event_type="source.health",
        )

        yield event
