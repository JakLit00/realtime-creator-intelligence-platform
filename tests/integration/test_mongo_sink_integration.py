import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from pymongo import MongoClient
from pymongo.errors import DuplicateKeyError

from src.serving.mongo_sink import MongoServingSink
from src.serving.schema import (
    AUDIENCE_COLLECTION,
    CHAT_COLLECTION,
    DATABASE_NAME,
    HEALTH_COLLECTION,
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_MONGODB_INTEGRATION") != "1",
    reason="MongoDB integration tests are disabled.",
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

START = datetime(2026, 12, 16, 12, 0, tzinfo=UTC)
END = START + timedelta(minutes=1)


def create_chat_row(channel_id: str) -> dict[str, Any]:
    return {
        "source": "synthetic",
        "channel_id": channel_id,
        "window_start": START,
        "window_end": END,
        "message_count": 10,
        "classified_count": 8,
        "classification_coverage": 0.8,
        **dict.fromkeys(INTENT_COUNT_FIELDS, 0),
        **dict.fromkeys(TECHNICAL_COUNT_FIELDS, 0),
        "question_count": 5,
        "reaction_count": 3,
        "unclassified_count": 2,
        "farewell_count": 2,
        "farewell_evaluated_count": 8,
    }


def create_audience_row(
    channel_id: str,
    *,
    online: bool,
) -> dict[str, Any]:
    return {
        "source": "synthetic",
        "channel_id": channel_id,
        "stream_id": f"{channel_id}-stream" if online else None,
        "window_start": START,
        "window_end": END,
        "snapshot_count": 2,
        "viewer_sample_count": 2 if online else 0,
        "viewer_avg": 150.0 if online else None,
        "viewer_min": 100 if online else None,
        "viewer_max": 200 if online else None,
        "viewer_latest": 200 if online else None,
        "first_observed_at": START,
        "last_observed_at": START + timedelta(seconds=30),
        "category_id": "test-category" if online else None,
        "status": "ONLINE" if online else "OFFLINE",
        "stream_started_at": (START - timedelta(hours=1) if online else None),
    }


def create_health_row(
    gap_id: str,
    *,
    closed: bool,
) -> dict[str, Any]:
    return {
        "source": "synthetic",
        "event_id": f"{gap_id}-{'closed' if closed else 'open'}",
        "event_time": END if closed else START,
        "ingested_at": END,
        "channel_id": None,
        "stream_id": None,
        "gap_id": gap_id,
        "source_session_id": f"{gap_id}-session",
        "transport": "SYNTHETIC",
        "status": "GAP_CLOSED" if closed else "GAP_OPEN",
        "reason": "CONNECTION_LOST",
        "gap_start": START,
        "gap_end": END if closed else None,
        "gap_duration_us": 60_000_000 if closed else None,
    }


def test_mongodb_serving_sink() -> None:
    run_id = f"integration-{uuid4().hex}"

    gap_a = f"{run_id}-a"
    gap_b = f"{run_id}-b"

    window_filter = {
        "source": "synthetic",
        "channel_id": run_id,
    }

    health_filter = {
        "source": "synthetic",
        "gap_id": {"$in": [gap_a, gap_b]},
    }

    password = (
        (PROJECT_ROOT / "secrets" / "mongo_writer.txt")
        .read_text(
            encoding="utf-8-sig",
        )
        .strip()
    )

    with MongoClient(
        host="127.0.0.1",
        port=27017,
        username="pipeline_writer",
        password=password,
        authSource=DATABASE_NAME,
        serverSelectionTimeoutMS=5000,
        tz_aware=True,
    ) as client:
        client.admin.command("ping")

        print("\nPASS: MongoDB writer connection")

        database = client[DATABASE_NAME]

        sink = MongoServingSink(
            database,
            batch_size=2,
        )

        chat = database[CHAT_COLLECTION]
        audience = database[AUDIENCE_COLLECTION]
        health = database[HEALTH_COLLECTION]

        try:
            # Chat aggregation and replay.
            chat_row = create_chat_row(run_id)

            assert sink.write(CHAT_COLLECTION, [chat_row]) == 1

            original_chat = chat.find_one(window_filter)

            assert original_chat is not None

            assert (
                sink.write(
                    CHAT_COLLECTION,
                    [chat_row, chat_row, chat_row],
                )
                == 3
            )

            assert chat.count_documents(window_filter) == 1

            replayed_chat = chat.find_one(window_filter)

            assert replayed_chat == original_chat
            assert replayed_chat["message_count"] == 10
            assert replayed_chat["farewell_count"] == 2
            assert replayed_chat["farewell_evaluated_count"] == 8

            print("PASS: Farewell aggregate persistence")

            print("PASS: Chat window idempotency")
            print("PASS: Stable document identity")

            # Verify the unique business key independently.
            duplicate = {field: value for field, value in original_chat.items() if field != "_id"}

            with pytest.raises(DuplicateKeyError):
                chat.insert_one(duplicate)

            print("PASS: Unique business key enforcement")

            # Audience aggregation and replay.
            online = create_audience_row(
                run_id,
                online=True,
            )

            offline = create_audience_row(
                run_id,
                online=False,
            )

            for _ in range(3):
                assert (
                    sink.write(
                        AUDIENCE_COLLECTION,
                        [online, offline],
                    )
                    == 2
                )

            assert audience.count_documents(window_filter) == 2

            online_document = audience.find_one(
                {
                    **window_filter,
                    "status": "ONLINE",
                },
            )

            offline_document = audience.find_one(
                {
                    **window_filter,
                    "status": "OFFLINE",
                },
            )

            assert online_document is not None
            assert offline_document is not None

            assert online_document["viewer_avg"] == 150.0
            assert online_document["viewer_latest"] == 200
            assert online_document["viewer_sample_count"] == 2

            assert offline_document["stream_id"] is None
            assert offline_document["viewer_avg"] is None
            assert offline_document["viewer_sample_count"] == 0

            print("PASS: Audience window idempotency")
            print("PASS: Offline stream handling")
            print("PASS: Nullable stream identity")

            # Normal gap lifecycle.
            open_a = create_health_row(gap_a, closed=False)
            close_a = create_health_row(gap_a, closed=True)

            sink.write(HEALTH_COLLECTION, [open_a, open_a])

            gap_document = health.find_one(
                {"source": "synthetic", "gap_id": gap_a},
            )

            assert gap_document is not None
            assert gap_document["status"] == "GAP_OPEN"

            sink.write(HEALTH_COLLECTION, [close_a, close_a])

            closed_a = health.find_one(
                {"source": "synthetic", "gap_id": gap_a},
            )

            assert closed_a is not None
            assert closed_a["status"] == "GAP_CLOSED"
            assert closed_a["gap_duration_us"] == 60_000_000
            assert closed_a["_id"] == gap_document["_id"]

            print("PASS: Gap lifecycle")
            print("PASS: Duplicate gap transition handling")

            # Late open event must not reopen an existing gap.
            sink.write(HEALTH_COLLECTION, [open_a])

            assert (
                health.find_one(
                    {"source": "synthetic", "gap_id": gap_a},
                )
                == closed_a
            )

            print("PASS: Late gap opening protection")

            # Gap closure arrives before the opening event.
            open_b = create_health_row(gap_b, closed=False)
            close_b = create_health_row(gap_b, closed=True)

            sink.write(
                HEALTH_COLLECTION,
                [close_b, open_b, close_b, open_b],
            )

            closed_b = health.find_one(
                {"source": "synthetic", "gap_id": gap_b},
            )

            assert closed_b is not None
            assert closed_b["status"] == "GAP_CLOSED"
            assert closed_b["gap_duration_us"] == 60_000_000

            assert health.count_documents(health_filter) == 2

            print("PASS: Out-of-order gap transitions")

            # Final reconciliation.
            assert chat.count_documents(window_filter) == 1
            assert audience.count_documents(window_filter) == 2
            assert health.count_documents(health_filter) == 2

            print("PASS: Final document reconciliation")
            print("Chat documents: 1")
            print("Audience documents: 2")
            print("Health documents: 2")

        finally:
            chat.delete_many(window_filter)
            audience.delete_many(window_filter)
            health.delete_many(health_filter)

            assert chat.count_documents(window_filter) == 0
            assert audience.count_documents(window_filter) == 0
            assert health.count_documents(health_filter) == 0

            print("PASS: Test data cleanup")

        print("MongoDB sink integration: PASS")
