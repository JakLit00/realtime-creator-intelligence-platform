import json
import os
import re
import time
from collections import Counter
from pathlib import Path
from tempfile import TemporaryDirectory

from infrastructure.streaming.benchmark_pipeline import (
    CHANNEL_COUNT,
    DUPLICATE_COUNT,
    INTENTS,
    INVALID_COUNT,
    MESSAGE_COUNT,
    TECHNICAL_TOPICS,
    encode,
    make_event,
    memory_peak_mib,
    publish,
    read_test_source,
    run_pipeline,
    timestamp,
)
from src.common.topics import EVENT_TOPICS
from src.common.validation import validate_event
from src.serving.mongo_sink import MongoServingSink
from src.serving.runtime import (
    create_writer_client,
    verify_serving_collections,
)
from src.serving.schema import (
    AUDIENCE_COLLECTION,
    CHAT_COLLECTION,
    DATABASE_NAME,
    HEALTH_COLLECTION,
)
from src.streaming.chat_aggregates import INTENT_COUNT_COLUMNS
from src.streaming.main import create_spark_session
from src.streaming.mongo_adapter import build_mongo_sinks
from src.streaming.pipeline import (
    CHECKPOINT_NAMES,
    StreamingConfig,
    project_pipeline_frames,
)
from src.streaming.source import decode_kafka_dataframe


def main() -> None:
    prefix = os.environ["SPARK_BENCHMARK_PREFIX"]

    match = re.fullmatch(
        r"creator\.smoke\.mongo\.([a-f0-9]{32})",
        prefix,
    )

    if match is None:
        raise ValueError("Invalid MongoDB benchmark prefix.")

    run_id = match.group(1)

    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

    chat_topic = f"{prefix}.chat"
    audience_topic = f"{prefix}.audience"
    health_topic = f"{prefix}.health"
    dlq_topic = f"{prefix}.dlq"

    channels = [f"mongo-benchmark-{run_id}-{index}" for index in range(CHANNEL_COUNT)]

    gap_id = f"mongo-benchmark-{run_id}-gap"

    window_filter = {
        "source": "synthetic",
        "channel_id": {"$in": channels},
    }

    health_filter = {
        "source": "synthetic",
        "gap_id": gap_id,
    }

    spark = create_spark_session()

    spark.sparkContext.setLogLevel("ERROR")

    chat_records = []
    expected_counts: Counter = Counter()

    try:
        with create_writer_client() as client:
            database = client[DATABASE_NAME]

            verify_serving_collections(database)

            chat = database[CHAT_COLLECTION]
            audience = database[AUDIENCE_COLLECTION]
            health = database[HEALTH_COLLECTION]

            try:
                for index in range(MESSAGE_COUNT):
                    channel = channels[index % CHANNEL_COUNT]

                    intent = INTENTS[(index // CHANNEL_COUNT) % len(INTENTS)]

                    classified = intent != "UNCLASSIFIED"

                    topic = (
                        TECHNICAL_TOPICS[(index // 80) % len(TECHNICAL_TOPICS)]
                        if intent == "TECHNICAL_ISSUE"
                        else None
                    )

                    event = make_event(
                        "chat.signal",
                        f"{run_id}-chat-{index}",
                        index % 60,
                        {
                            "intent": intent,
                            "topic": topic,
                            "confidence": 0.9 if classified else None,
                            "model_version": ("benchmark-model-v1" if classified else None),
                        },
                        channel_id=channel,
                    )

                    chat_records.append(encode(event))

                    expected_counts[(channel, intent)] += 1

                chat_records.extend(
                    chat_records[:DUPLICATE_COUNT],
                )

                chat_records.extend(
                    [(channels[index], "invalid-json") for index in range(INVALID_COUNT)],
                )

                audience_records = [
                    encode(
                        make_event(
                            "stream.snapshot",
                            f"{run_id}-snapshot-{index}-{seconds}",
                            seconds,
                            {
                                "status": "ONLINE",
                                "category_id": "benchmark-category",
                                "viewer_count": viewers + index,
                                "started_at": timestamp(-3600),
                            },
                            channel_id=channel,
                            stream_id=f"{channel}-stream",
                        ),
                    )
                    for index, channel in enumerate(channels)
                    for seconds, viewers in ((0, 100), (30, 200))
                ]

                health_records = [
                    encode(
                        make_event(
                            "source.health",
                            f"{run_id}-health-{status}",
                            seconds,
                            {
                                "gap_id": gap_id,
                                "source_session_id": f"{run_id}-session",
                                "transport": "SYNTHETIC",
                                "status": status,
                                "reason": "CONNECTION_LOST",
                                "gap_start": timestamp(0),
                                "gap_end": (timestamp(seconds) if status == "GAP_CLOSED" else None),
                            },
                            channel_id=None,
                            stream_id=None,
                        ),
                    )
                    for status, seconds in (
                        ("GAP_OPEN", 0),
                        ("GAP_CLOSED", 30),
                    )
                ]

                publish_started = time.perf_counter()

                publish(spark, bootstrap, chat_topic, chat_records)

                publish(
                    spark,
                    bootstrap,
                    audience_topic,
                    audience_records,
                )

                publish(
                    spark,
                    bootstrap,
                    health_topic,
                    health_records,
                )

                publish_seconds = time.perf_counter() - publish_started

                print("Kafka benchmark publication: PASS")

                mappings = {
                    chat_topic: EVENT_TOPICS["chat.signal"],
                    audience_topic: EVENT_TOPICS["stream.snapshot"],
                    health_topic: EVENT_TOPICS["source.health"],
                }

                def decoded_topic(physical_topic: str):
                    return decode_kafka_dataframe(
                        read_test_source(
                            spark,
                            bootstrap,
                            {
                                physical_topic: mappings[physical_topic],
                            },
                        ),
                    )

                frames = project_pipeline_frames(
                    decoded_topic(chat_topic),
                    decoded_topic(audience_topic),
                    decoded_topic(health_topic),
                    decode_kafka_dataframe(
                        read_test_source(
                            spark,
                            bootstrap,
                            mappings,
                        ),
                    ),
                    source="synthetic",
                )

                with TemporaryDirectory(
                    dir="/app/checkpoints",
                ) as directory:
                    config = StreamingConfig(
                        bootstrap_servers=bootstrap,
                        source="synthetic",
                        checkpoint_root=Path(directory),
                    )

                    sink = MongoServingSink(database)

                    sinks = build_mongo_sinks(sink)

                    processing_seconds = run_pipeline(
                        frames,
                        sinks,
                        config,
                        dlq_topic,
                    )

                    assert chat.count_documents(window_filter) == 0
                    assert audience.count_documents(window_filter) == 0

                    print("Unfinalized window isolation: PASS")

                    advance_chat = make_event(
                        "chat.signal",
                        f"{run_id}-advance-chat",
                        181,
                        {
                            "intent": "OTHER",
                            "topic": None,
                            "confidence": 0.9,
                            "model_version": "benchmark-model-v1",
                        },
                        channel_id=channels[0],
                    )

                    advance_audience = make_event(
                        "stream.snapshot",
                        f"{run_id}-advance-audience",
                        181,
                        {
                            "status": "ONLINE",
                            "category_id": "benchmark-category",
                            "viewer_count": 200,
                            "started_at": timestamp(-3600),
                        },
                        channel_id=channels[0],
                        stream_id=f"{channels[0]}-stream",
                    )

                    publish(
                        spark,
                        bootstrap,
                        chat_topic,
                        [encode(advance_chat)],
                    )

                    publish(
                        spark,
                        bootstrap,
                        audience_topic,
                        [encode(advance_audience)],
                    )

                    finalization_seconds = run_pipeline(
                        frames,
                        sinks,
                        config,
                        dlq_topic,
                    )

                    chat_rows = list(
                        chat.find(window_filter).sort(
                            "channel_id",
                            1,
                        ),
                    )

                    audience_rows = list(
                        audience.find(window_filter).sort(
                            "channel_id",
                            1,
                        ),
                    )

                    health_document = health.find_one(
                        health_filter,
                    )

                    assert len(chat_rows) == CHANNEL_COUNT
                    assert len(audience_rows) == CHANNEL_COUNT

                    accepted_messages = sum(row["message_count"] for row in chat_rows)

                    assert accepted_messages == MESSAGE_COUNT

                    for row in chat_rows:
                        for intent, column in INTENT_COUNT_COLUMNS.items():
                            assert row[column] == expected_counts[(row["channel_id"], intent)]

                    for row in audience_rows:
                        index = channels.index(row["channel_id"])

                        assert row["snapshot_count"] == 2
                        assert row["viewer_sample_count"] == 2
                        assert row["viewer_avg"] == 150 + index
                        assert row["viewer_min"] == 100 + index
                        assert row["viewer_max"] == 200 + index

                    assert health_document is not None
                    assert health.count_documents(health_filter) == 1
                    assert health_document["status"] == "GAP_CLOSED"
                    assert health_document["gap_duration_us"] == 30_000_000

                    print("Chat count reconciliation: PASS")
                    print("Intent distribution reconciliation: PASS")
                    print("Audience reconciliation: PASS")
                    print("Source health lifecycle: PASS")

                    # Restart all queries using the same checkpoints.
                    run_pipeline(
                        frames,
                        sinks,
                        config,
                        dlq_topic,
                    )

                    assert (
                        list(
                            chat.find(window_filter).sort("channel_id", 1),
                        )
                        == chat_rows
                    )

                    assert (
                        list(
                            audience.find(window_filter).sort("channel_id", 1),
                        )
                        == audience_rows
                    )

                    assert (
                        health.find_one(
                            health_filter,
                        )
                        == health_document
                    )

                    for name in CHECKPOINT_NAMES:
                        assert config.checkpoint_path(name).is_dir()

                    assert not spark.streams.active

                    print("Checkpoint restart: PASS")
                    print("MongoDB document stability: PASS")

                    dlq_rows = (
                        spark.read.format("kafka")
                        .option(
                            "kafka.bootstrap.servers",
                            bootstrap,
                        )
                        .option("subscribe", dlq_topic)
                        .option("startingOffsets", "earliest")
                        .option("endingOffsets", "latest")
                        .load()
                        .selectExpr("CAST(value AS STRING) AS value")
                        .collect()
                    )

                    dlq_ids = set()

                    for row in dlq_rows:
                        event = json.loads(row.value)

                        validate_event(
                            event,
                            expected_event_type="dead.letter",
                        )

                        assert event["payload"]["error_code"] == "DESERIALIZATION_FAILED"

                        dlq_ids.add(event["event_id"])

                    assert len(dlq_ids) == INVALID_COUNT

                    print("DLQ validation: PASS")

                    metrics = {
                        "unique_chat_messages": accepted_messages,
                        "intentional_duplicates": DUPLICATE_COUNT,
                        "unique_dlq_events": len(dlq_ids),
                        "chat_windows": len(chat_rows),
                        "audience_windows": len(audience_rows),
                        "health_gaps": 1,
                        "mongodb_documents": (len(chat_rows) + len(audience_rows) + 1),
                        "kafka_publish_seconds": round(
                            publish_seconds,
                            3,
                        ),
                        "processing_seconds": round(
                            processing_seconds,
                            3,
                        ),
                        "window_finalization_seconds": round(
                            finalization_seconds,
                            3,
                        ),
                        "backlog_messages_per_second": round(
                            MESSAGE_COUNT / processing_seconds,
                            2,
                        ),
                        "finalized_messages_per_second": round(
                            MESSAGE_COUNT / (processing_seconds + finalization_seconds),
                            2,
                        ),
                        "container_memory_peak_mib": memory_peak_mib(),
                    }

                    print("\nBENCHMARK RESULTS")
                    print(json.dumps(metrics, indent=2))

            finally:
                chat.delete_many(window_filter)
                audience.delete_many(window_filter)
                health.delete_many(health_filter)

                assert chat.count_documents(window_filter) == 0
                assert audience.count_documents(window_filter) == 0
                assert health.count_documents(health_filter) == 0

                print("MongoDB benchmark data cleanup: PASS")

        print("MongoDB pipeline benchmark: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
