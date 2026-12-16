import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest
from pymongo import MongoClient

from src.insights.insight_service import InsightService
from src.insights.llm import (
    DEFAULT_MODEL,
    PROMPT_VERSION,
    generate_insight,
)
from src.insights.repository import InsightsRepository
from src.insights.schema import (
    ANOMALIES_COLLECTION,
    INSIGHT_FIELDS,
    INSIGHTS_COLLECTION,
)
from src.insights.storage import InsightsStore
from src.serving.mongo_sink import MongoServingSink
from src.serving.schema import (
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

NOW = datetime(2026, 12, 16, 12, 30, tzinfo=UTC)


def create_client(
    username: str,
    secret: str,
) -> MongoClient[dict[str, Any]]:
    password = (
        (PROJECT_ROOT / "secrets" / secret)
        .read_text(
            encoding="utf-8-sig",
        )
        .strip()
    )

    return MongoClient(
        host="127.0.0.1",
        port=27017,
        username=username,
        password=password,
        authSource=DATABASE_NAME,
        serverSelectionTimeoutMS=5000,
        tz_aware=True,
    )


def chat_row(
    channel_id: str,
    start: datetime,
    *,
    anomalous: bool = False,
) -> dict[str, Any]:
    return {
        "source": "synthetic",
        "channel_id": channel_id,
        "window_start": start,
        "window_end": start + timedelta(minutes=1),
        "message_count": 200 if anomalous else 100,
        "classified_count": 180 if anomalous else 90,
        "classification_coverage": 0.9,
        **dict.fromkeys(INTENT_COUNT_FIELDS, 0),
        **dict.fromkeys(TECHNICAL_COUNT_FIELDS, 0),
        "question_count": 100 if anomalous else 20,
        "positive_feedback_count": 60 if anomalous else 30,
        "reaction_count": 20 if anomalous else 40,
        "unclassified_count": 20 if anomalous else 10,
    }


def test_insights_storage_roundtrip() -> None:
    run_id = f"insights-test-{uuid4().hex}"

    gap_id = f"{run_id}-gap"

    scope = {
        "source": "synthetic",
        "channel_id": run_id,
    }

    health_scope = {
        "source": "synthetic",
        "gap_id": gap_id,
    }

    with (
        create_client(
            "pipeline_writer",
            "mongo_writer.txt",
        ) as writer,
        create_client(
            "dashboard_reader",
            "mongo_reader.txt",
        ) as reader,
    ):
        database = writer[DATABASE_NAME]

        reader_database = reader[DATABASE_NAME]

        mongo_sink = MongoServingSink(database)

        repository = InsightsRepository(
            reader_database,
        )

        store = InsightsStore(database)

        try:
            baseline = [
                chat_row(
                    run_id,
                    NOW - timedelta(minutes=index),
                )
                for index in range(1, 21)
            ]

            current = chat_row(
                run_id,
                NOW,
                anomalous=True,
            )

            mongo_sink.write(
                CHAT_COLLECTION,
                [*baseline, current],
            )

            assert (
                len(
                    repository.load_history("chat", current),
                )
                == 20
            )

            print("\nPASS: MongoDB historical window extraction")

            evaluation = repository.evaluate(
                "chat",
                current,
            )

            detected_metrics = {
                metric
                for metric, result in evaluation.results.items()
                if result.status == "ANOMALY"
            }

            assert detected_metrics == {
                "message_count",
                "question_share",
                "reaction_share",
            }

            print("PASS: Anomaly detection from MongoDB aggregates")

            first = store.persist_evaluation(
                "chat",
                current,
                evaluation,
            )

            assert len(first) == 3

            assert len({document["group_id"] for document in first}) == 1

            print("PASS: Anomaly group persistence")

            replay = store.persist_evaluation(
                "chat",
                current,
                evaluation,
            )

            assert replay == first

            assert database[ANOMALIES_COLLECTION].count_documents(scope) == 3

            print("PASS: Idempotent anomaly replay")
            print("PASS: Stable anomaly identifiers")

            next_window = NOW + timedelta(minutes=1)

            affected_row = chat_row(
                run_id,
                next_window,
                anomalous=True,
            )

            mongo_sink.write(
                CHAT_COLLECTION,
                [affected_row],
            )

            gap_start = next_window + timedelta(seconds=10)

            gap_end = next_window + timedelta(seconds=20)

            mongo_sink.write(
                HEALTH_COLLECTION,
                [
                    {
                        "source": "synthetic",
                        "event_id": f"{run_id}-close",
                        "event_time": gap_end,
                        "ingested_at": gap_end,
                        "channel_id": run_id,
                        "stream_id": None,
                        "gap_id": gap_id,
                        "source_session_id": f"{run_id}-session",
                        "transport": "EVENTSUB",
                        "status": "GAP_CLOSED",
                        "reason": "CONNECTION_LOST",
                        "gap_start": gap_start,
                        "gap_end": gap_end,
                        "gap_duration_us": 10_000_000,
                    },
                ],
            )

            affected_evaluation = repository.evaluate(
                "chat",
                affected_row,
            )

            assert affected_evaluation.status == "GAP_OVERLAP"

            assert (
                store.persist_evaluation(
                    "chat",
                    affected_row,
                    affected_evaluation,
                )
                == []
            )

            print("PASS: Source gap suppression")
            print("Detected anomalies: 3")
            print("Anomaly groups: 1")

        finally:
            database[CHAT_COLLECTION].delete_many(scope)

            database[ANOMALIES_COLLECTION].delete_many(scope)

            database[HEALTH_COLLECTION].delete_many(
                health_scope,
            )

            assert database[ANOMALIES_COLLECTION].count_documents(scope) == 0

            print("PASS: Insights test data cleanup")

        print("Insights storage integration: PASS")


@pytest.mark.skipif(
    os.getenv("RUN_OLLAMA_INTEGRATION") != "1",
    reason="Ollama integration tests are disabled.",
)
def test_generated_insight_roundtrip() -> None:
    run_id = f"llm-test-{uuid4().hex}"

    scope = {
        "source": "synthetic",
        "channel_id": run_id,
    }

    with (
        create_client(
            "pipeline_writer",
            "mongo_writer.txt",
        ) as writer,
        create_client(
            "dashboard_reader",
            "mongo_reader.txt",
        ) as reader,
    ):
        database = writer[DATABASE_NAME]
        reader_database = reader[DATABASE_NAME]

        mongo_sink = MongoServingSink(database)
        repository = InsightsRepository(reader_database)
        store = InsightsStore(database)
        service = InsightService(database)

        collection = database[INSIGHTS_COLLECTION]

        try:
            baseline = [
                chat_row(
                    run_id,
                    NOW - timedelta(minutes=index),
                )
                for index in range(1, 21)
            ]

            current = chat_row(
                run_id,
                NOW,
                anomalous=True,
            )

            mongo_sink.write(
                CHAT_COLLECTION,
                [*baseline, current],
            )

            print("\nPASS: Historical aggregates persisted")

            evaluation = repository.evaluate(
                "chat",
                current,
            )

            anomalies = store.persist_evaluation(
                "chat",
                current,
                evaluation,
            )

            assert len(anomalies) == 3

            group_id = anomalies[0]["group_id"]

            print("PASS: Anomaly detection and persistence")

            assert collection.count_documents(scope) == 0

            with patch(
                "src.insights.insight_service.generate_insight",
                wraps=generate_insight,
            ) as generator:
                first = service.generate_or_load(group_id)

            generator.assert_called_once()

            print("PASS: Real Ollama inference")

            assert first["model"] == DEFAULT_MODEL
            assert first["prompt_version"] == PROMPT_VERSION

            assert first["anomaly_ids"] == sorted(anomaly["anomaly_id"] for anomaly in anomalies)

            print("PASS: Anomaly reference integrity")
            print("PASS: Model and prompt metadata")

            assert first["summary"] == (
                "Above baseline: message count, question share. Below baseline: reaction share."
            )

            print("PASS: Deterministic factual summary")

            assert first["suggested_action"].strip()

            assert set(first) == {
                *INSIGHT_FIELDS,
                "_id",
            }

            assert collection.count_documents(scope) == 1

            print("PASS: Generated insight schema")
            print("PASS: Data minimization")

            reader_document = reader_database[INSIGHTS_COLLECTION].find_one(
                {
                    "insight_id": first["insight_id"],
                }
            )

            assert reader_document == first

            print("PASS: Read-only serving access")

            restarted_service = InsightService(database)

            with patch(
                "src.insights.insight_service.generate_insight",
                side_effect=AssertionError("Repeated inference is not allowed."),
            ) as generator:
                replay = restarted_service.generate_or_load(
                    group_id,
                )

            generator.assert_not_called()

            assert replay == first
            assert replay["_id"] == first["_id"]
            assert replay["generated_at"] == first["generated_at"]

            assert collection.count_documents(scope) == 1

            print("PASS: Repeated inference prevention")
            print("PASS: Insight identity preservation")
            print("PASS: Original generation timestamp preserved")
            print("PASS: Idempotent insight replay")

            print(f"\nModel: {first['model']}")
            print(f"Prompt: {first['prompt_version']}")
            print(f"Insight ID: {first['insight_id']}")
            print(f"Summary: {first['summary']}")
            print(f"Suggested action: {first['suggested_action']}")

            print("\nGenerated insights: 1")
            print("Referenced anomalies: 3")

        finally:
            collection.delete_many(scope)

            database[ANOMALIES_COLLECTION].delete_many(
                scope,
            )

            database[CHAT_COLLECTION].delete_many(
                scope,
            )

            assert collection.count_documents(scope) == 0

            assert (
                database[ANOMALIES_COLLECTION].count_documents(
                    scope,
                )
                == 0
            )

            assert database[CHAT_COLLECTION].count_documents(scope) == 0

            print("PASS: Test data cleanup")

        print("MongoDB and Ollama integration: PASS")
