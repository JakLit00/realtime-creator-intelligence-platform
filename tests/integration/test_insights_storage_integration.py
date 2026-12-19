import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from socket import AF_INET, SOCK_STREAM, socket
from typing import Any
from unittest.mock import patch
from uuid import uuid4

import pytest
from pymongo import MongoClient

from src.insights.insight_service import InsightService
from src.insights.llm import (
    DEFAULT_MODEL,
    FALLBACK_MODEL,
    PROMPT_VERSION,
    RULES_MODEL,
    generate_insight,
)
from src.insights.queue_worker import InsightQueueWorker
from src.insights.repository import InsightsRepository
from src.insights.schema import (
    ANOMALIES_COLLECTION,
    INSIGHT_FIELDS,
    INSIGHTS_COLLECTION,
    WORK_ITEMS_COLLECTION,
)
from src.insights.storage import InsightsStore
from src.insights.work_items import WorkItemStore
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

            print("PASS: Recommendation generation")

            assert first["model"] in {DEFAULT_MODEL, RULES_MODEL, FALLBACK_MODEL}
            assert first["prompt_version"] == PROMPT_VERSION

            assert first["anomaly_ids"] == sorted(anomaly["anomaly_id"] for anomaly in anomalies)

            print("PASS: Anomaly reference integrity")
            print("PASS: Model and prompt metadata")

            assert first["summary"] == (
                "Message count: 200.0 vs 100.0 baseline (+100.0). "
                "Question share: 50.0% vs 20.0% baseline (+30.0 pp). "
                "Reaction share: 10.0% vs 40.0% baseline (-30.0 pp)."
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


def test_work_item_roundtrip() -> None:
    run_id = f"work-item-test-{uuid4().hex}"

    scope = {
        "source": "synthetic",
        "channel_id": run_id,
    }

    with create_client(
        "pipeline_writer",
        "mongo_writer.txt",
    ) as writer:
        database = writer[DATABASE_NAME]
        mongo_sink = MongoServingSink(database)
        work_items = WorkItemStore(database)

        collection = database[WORK_ITEMS_COLLECTION]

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

            windows = work_items.find_unprocessed(
                "chat",
                "synthetic",
                limit=100,
                channel_id=run_id,
            )

            assert len(windows) == 21

            assert [window["window_start"] for window in windows] == sorted(
                window["window_start"] for window in windows
            )

            print("\nPASS: Unprocessed window discovery")
            print("PASS: Chronological processing order")

            limited = work_items.find_unprocessed(
                "chat",
                "synthetic",
                limit=5,
                channel_id=run_id,
            )

            assert len(limited) == 5

            print("PASS: Batch size enforcement")

            results = [work_items.process_window("chat", window) for window in windows]

            assert sum(result["status"] == "NO_ANOMALY" for result in results) == 20

            pending = results[-1]

            assert pending["status"] == "PENDING"
            assert pending["attempt_count"] == 0
            assert len(pending["anomaly_ids"]) == 3
            assert pending["insight_id"] is None
            assert pending["next_attempt_at"] is not None

            print("PASS: Normal window registration")
            print("PASS: Pending insight creation")

            assert collection.count_documents(scope) == 21

            assert (
                work_items.find_unprocessed(
                    "chat",
                    "synthetic",
                    channel_id=run_id,
                )
                == []
            )

            print("PASS: Processed window exclusion")

            restarted = WorkItemStore(database)

            with patch(
                "src.insights.repository.InsightsRepository.evaluate",
                side_effect=AssertionError("Repeated evaluation is not allowed."),
            ):
                replay = restarted.process_window(
                    "chat",
                    current,
                )

            assert replay == pending
            assert collection.count_documents(scope) == 21

            print("PASS: Worker restart recovery")
            print("PASS: Duplicate evaluation prevention")

            late_window = chat_row(
                run_id,
                NOW - timedelta(minutes=21),
            )

            mongo_sink.write(
                CHAT_COLLECTION,
                [late_window],
            )

            late_records = restarted.find_unprocessed(
                "chat",
                "synthetic",
                channel_id=run_id,
            )

            assert len(late_records) == 1

            assert late_records[0]["window_start"] == late_window["window_start"]

            late_result = restarted.process_window(
                "chat",
                late_records[0],
            )

            assert late_result["status"] == "NO_ANOMALY"

            print("PASS: Late historical window discovery")

            affected_start = NOW + timedelta(minutes=1)

            affected_row = chat_row(
                run_id,
                affected_start,
                anomalous=True,
            )

            mongo_sink.write(
                CHAT_COLLECTION,
                [affected_row],
            )

            gap_start = affected_start + timedelta(seconds=10)
            gap_end = affected_start + timedelta(seconds=20)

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
                        "gap_id": f"{run_id}-gap",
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

            suppressed = restarted.process_window(
                "chat",
                affected_row,
            )

            assert suppressed["status"] == "SUPPRESSED"
            assert suppressed["evaluation_status"] == "GAP_OVERLAP"
            assert suppressed["anomaly_ids"] == []
            assert suppressed["next_attempt_at"] is None

            print("PASS: Source gap suppression")

            assert (
                restarted.find_unprocessed(
                    "chat",
                    "twitch",
                    channel_id=run_id,
                )
                == []
            )

            print("PASS: Source isolation")

            online = {
                "source": "synthetic",
                "channel_id": run_id,
                "stream_id": f"{run_id}-stream",
                "window_start": NOW,
                "window_end": NOW + timedelta(minutes=1),
                "snapshot_count": 2,
                "viewer_sample_count": 2,
                "viewer_avg": 150.0,
                "viewer_min": 100,
                "viewer_max": 200,
                "viewer_latest": 200,
                "first_observed_at": NOW,
                "last_observed_at": NOW + timedelta(seconds=30),
                "category_id": "test-category",
                "status": "ONLINE",
                "stream_started_at": NOW - timedelta(hours=1),
            }

            offline = {
                **online,
                "stream_id": None,
                "viewer_sample_count": 0,
                "viewer_avg": None,
                "viewer_min": None,
                "viewer_max": None,
                "viewer_latest": None,
                "category_id": None,
                "status": "OFFLINE",
                "stream_started_at": None,
            }

            mongo_sink.write(
                AUDIENCE_COLLECTION,
                [online, offline],
            )

            audience_windows = restarted.find_unprocessed(
                "audience",
                "synthetic",
                channel_id=run_id,
            )

            assert len(audience_windows) == 2

            online_result = restarted.process_window(
                "audience",
                online,
            )

            assert online_result["status"] == "NO_ANOMALY"

            remaining = restarted.find_unprocessed(
                "audience",
                "synthetic",
                channel_id=run_id,
            )

            assert len(remaining) == 1
            assert remaining[0]["stream_id"] is None

            offline_result = restarted.process_window(
                "audience",
                offline,
            )

            assert offline_result["status"] == "SUPPRESSED"
            assert offline_result["evaluation_status"] == "OFFLINE"

            assert (
                restarted.find_unprocessed(
                    "audience",
                    "synthetic",
                    channel_id=run_id,
                )
                == []
            )

            print("PASS: Chat and audience isolation")
            print("PASS: Stream identity isolation")
            print("PASS: Offline window suppression")

            assert collection.count_documents(scope) == 25

            assert (
                collection.count_documents(
                    {
                        **scope,
                        "status": "PENDING",
                    }
                )
                == 1
            )

            assert (
                collection.count_documents(
                    {
                        **scope,
                        "status": "NO_ANOMALY",
                    }
                )
                == 22
            )

            assert (
                collection.count_documents(
                    {
                        **scope,
                        "status": "SUPPRESSED",
                    }
                )
                == 2
            )

            print("\nWork items: 25")
            print("Pending: 1")
            print("No anomaly: 22")
            print("Suppressed: 2")

        finally:
            for collection_name in (
                WORK_ITEMS_COLLECTION,
                ANOMALIES_COLLECTION,
                CHAT_COLLECTION,
                AUDIENCE_COLLECTION,
                HEALTH_COLLECTION,
            ):
                database[collection_name].delete_many(scope)

                assert database[collection_name].count_documents(scope) == 0

            print("PASS: Work item test data cleanup")

        print("Work item integration: PASS")


@pytest.mark.skipif(
    os.getenv("RUN_OLLAMA_INTEGRATION") != "1",
    reason="Ollama integration tests are disabled.",
)
def test_queue_worker_failure_recovery() -> None:
    run_id = f"queue-recovery-{uuid4().hex}"

    scope = {
        "source": "synthetic",
        "channel_id": run_id,
    }

    with create_client(
        "pipeline_writer",
        "mongo_writer.txt",
    ) as writer:
        database = writer[DATABASE_NAME]
        mongo_sink = MongoServingSink(database)
        work_items = WorkItemStore(database)
        worker = InsightQueueWorker(database)

        jobs = database[WORK_ITEMS_COLLECTION]
        insights = database[INSIGHTS_COLLECTION]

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

            pending = work_items.process_window(
                "chat",
                current,
            )

            assert pending["status"] == "PENDING"
            assert len(pending["anomaly_ids"]) == 3

            query = {
                "group_id": pending["group_id"],
            }

            print("\nPASS: Pending work item creation")

            # Simulate an unavailable HTTP endpoint without
            # stopping the actual Ollama service.
            with socket(AF_INET, SOCK_STREAM) as unavailable:
                unavailable.bind(("127.0.0.1", 0))

                port = unavailable.getsockname()[1]

                endpoint = f"http://127.0.0.1:{port}/api/chat"

                with patch(
                    "src.insights.llm.OLLAMA_ENDPOINT",
                    endpoint,
                ):
                    result = worker.process_next(
                        "synthetic",
                        channel_id=run_id,
                    )

            assert result == "PENDING"

            failed = jobs.find_one(query)

            assert failed is not None
            assert failed["status"] == "PENDING"
            assert failed["attempt_count"] == 1
            assert failed["last_error"] is not None

            assert failed["next_attempt_at"] > datetime.now(UTC)

            assert insights.count_documents(scope) == 0

            print("PASS: Real HTTP connection failure")
            print("PASS: Failed inference does not create insight")
            print("PASS: Retry scheduling persisted")

            restarted = InsightQueueWorker(database)

            assert (
                restarted.process_next(
                    "synthetic",
                    channel_id=run_id,
                )
                is None
            )

            print("PASS: Retry backoff survives worker restart")

            # Make the retry immediately eligible to avoid
            # waiting for the real backoff during tests.
            jobs.update_one(
                query,
                {
                    "$set": {
                        "next_attempt_at": (datetime.now(UTC) - timedelta(seconds=1)),
                    },
                },
            )

            with (
                patch.object(
                    restarted,
                    "_update_job",
                    side_effect=RuntimeError("Controlled post-write failure."),
                ),
                patch(
                    "src.insights.insight_service.generate_insight",
                    wraps=generate_insight,
                ) as generator,
                pytest.raises(
                    RuntimeError,
                    match="Controlled post-write failure",
                ),
            ):
                restarted.process_next(
                    "synthetic",
                    channel_id=run_id,
                )

            generator.assert_called_once()

            assert insights.count_documents(scope) == 1

            stored = insights.find_one(scope)

            assert stored is not None

            interrupted = jobs.find_one(query)

            assert interrupted is not None
            assert interrupted["status"] == "PENDING"
            assert interrupted["insight_id"] is None

            print("PASS: Ollama availability restored")
            print("PASS: Controlled post-write failure")
            print("PASS: Generated insight persisted before failure")
            print("PASS: Interrupted work remains recoverable")

            recovered_worker = InsightQueueWorker(database)

            with patch(
                "src.insights.insight_service.generate_insight",
                side_effect=AssertionError("Repeated inference is not allowed."),
            ) as generator:
                recovered = recovered_worker.process_next(
                    "synthetic",
                    channel_id=run_id,
                )

            generator.assert_not_called()

            assert recovered == "COMPLETED"

            completed = jobs.find_one(query)

            assert completed is not None
            assert completed["status"] == "COMPLETED"
            assert completed["attempt_count"] == 2

            assert completed["insight_id"] == stored["insight_id"]

            assert completed["next_attempt_at"] is None
            assert completed["last_error"] is None

            assert insights.count_documents(scope) == 1

            assert insights.find_one(scope) == stored

            print("PASS: Interrupted work recovered")
            print("PASS: Repeated inference prevented")
            print("PASS: Original insight preserved")
            print("PASS: Completed job references stored insight")
            print("PASS: Retry state cleared")

            assert (
                recovered_worker.process_next(
                    "synthetic",
                    channel_id=run_id,
                )
                is None
            )

            print("PASS: Completed job excluded from queue")

            print("\nFailed inference attempts: 1")
            print("Successful real inferences: 1")
            print("Repeated inferences: 0")
            print("Persisted insights: 1")
            print("Completed jobs: 1")

        finally:
            for collection_name in (
                WORK_ITEMS_COLLECTION,
                INSIGHTS_COLLECTION,
                ANOMALIES_COLLECTION,
                CHAT_COLLECTION,
            ):
                database[collection_name].delete_many(scope)

                assert database[collection_name].count_documents(scope) == 0

            print("PASS: Recovery test data cleanup")

        print("AI queue failure recovery: PASS")
