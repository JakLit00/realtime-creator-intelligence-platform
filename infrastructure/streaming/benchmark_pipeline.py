import json
import os
import time
from collections import Counter
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.topics import EVENT_TOPICS, event_partition_key
from src.common.validation import validate_event
from src.streaming.chat_aggregates import INTENT_COUNT_COLUMNS
from src.streaming.pipeline import (
    BatchSink,
    StreamingConfig,
    StreamingFrames,
    StreamingSinks,
    project_pipeline_frames,
    start_pipeline,
    stop_queries,
)
from src.streaming.source import decode_kafka_dataframe

MESSAGE_COUNT = 30_000
CHANNEL_COUNT = 10
DUPLICATE_COUNT = 100
INVALID_COUNT = 10

BASE_TIME = datetime(2026, 12, 15, 17, 0, 0, tzinfo=UTC)

INTENTS = (
    "QUESTION",
    "CONTENT_REQUEST",
    "TECHNICAL_ISSUE",
    "POSITIVE_FEEDBACK",
    "NEGATIVE_FEEDBACK",
    "REACTION",
    "OTHER",
    "UNCLASSIFIED",
)

TECHNICAL_TOPICS = (
    "AUDIO",
    "VIDEO",
    "CONNECTION",
    "OTHER",
    None,
)


def timestamp(seconds: int) -> str:
    return (BASE_TIME + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")


def make_event(
    event_type: str,
    event_id: str,
    seconds: int,
    payload: dict[str, Any],
    **overrides: Any,
) -> dict[str, Any]:
    event = {
        "schema_version": 1,
        "event_id": event_id,
        "event_type": event_type,
        "event_time": timestamp(seconds),
        "ingested_at": timestamp(seconds),
        "source": "synthetic",
        "channel_id": "benchmark-channel-0",
        "stream_id": None,
        "payload": payload,
    }

    event.update(overrides)

    return event


def encode(event: dict[str, Any]) -> tuple[str, str]:
    return (
        event_partition_key(event),
        json.dumps(
            event,
            separators=(",", ":"),
            allow_nan=False,
        ),
    )


def publish(
    spark: SparkSession,
    bootstrap: str,
    topic: str,
    records: list[tuple[str, str]],
) -> None:
    (
        spark.createDataFrame(
            records,
            "key STRING, value STRING",
        )
        .write.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", topic)
        .option("kafka.acks", "all")
        .option("kafka.enable.idempotence", "true")
        .save()
    )


def read_test_source(
    spark: SparkSession,
    bootstrap: str,
    topic_mapping: dict[str, str],
) -> DataFrame:
    logical_topics = F.create_map(
        *[F.lit(value) for item in topic_mapping.items() for value in item]
    )

    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("subscribe", ",".join(topic_mapping))
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("kafka.allow.auto.create.topics", "false")
        .option("maxOffsetsPerTrigger", "5000")
        .load()
        .withColumn(
            "topic",
            F.element_at(
                logical_topics,
                F.col("topic"),
            ),
        )
    )


def parquet_sink(directory: Path) -> BatchSink:
    def write_batch(
        batch: DataFrame,
        batch_id: int,
    ) -> None:
        target = directory / f"batch-{batch_id:08d}"

        batch.write.mode("overwrite").parquet(str(target))

    return write_batch


def read_output(
    spark: SparkSession,
    path: Path,
) -> DataFrame:
    return spark.read.option("recursiveFileLookup", "true").parquet(str(path))


def run_pipeline(
    frames: StreamingFrames,
    sinks: StreamingSinks,
    config: StreamingConfig,
    dlq_topic: str,
) -> float:
    started = time.perf_counter()

    queries = start_pipeline(
        frames,
        sinks,
        config,
        available_now=True,
        dlq_topic=dlq_topic,
    )

    try:
        for query in queries:
            if not query.awaitTermination(300):
                raise TimeoutError(f"Query timed out: {query.name}")

        for query in queries:
            progress = [item for item in query.recentProgress if item.numInputRows > 0]

            input_rows = sum(item.numInputRows for item in progress)

            duration_ms = sum(item.durationMs.get("triggerExecution", 0) for item in progress)

            rate = input_rows / (duration_ms / 1000) if duration_ms else 0.0

            print(
                f"{query.name}: "
                f"batches={len(progress)}, "
                f"input_rows={input_rows}, "
                f"active_batch_rate={rate:.2f}"
            )

        return time.perf_counter() - started

    finally:
        stop_queries(queries)


def memory_peak_mib() -> float | None:
    path = Path("/sys/fs/cgroup/memory.peak")

    if not path.is_file():
        return None

    return int(path.read_text().strip()) / (1024**2)


def main() -> None:
    prefix = os.environ["SPARK_BENCHMARK_PREFIX"]
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

    if not prefix.startswith("creator.smoke.benchmark."):
        raise ValueError("Invalid benchmark topic prefix.")

    chat_topic = f"{prefix}.chat"
    audience_topic = f"{prefix}.audience"
    health_topic = f"{prefix}.health"
    dlq_topic = f"{prefix}.dlq"

    spark = (
        SparkSession.builder.appName("spark-pipeline-benchmark")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    chat_records: list[tuple[str, str]] = []
    expected_counts: Counter = Counter()

    try:
        for index in range(MESSAGE_COUNT):
            channel = f"benchmark-channel-{index % CHANNEL_COUNT}"

            intent = INTENTS[(index // CHANNEL_COUNT) % len(INTENTS)]

            classified = intent != "UNCLASSIFIED"

            topic = (
                TECHNICAL_TOPICS[(index // 80) % len(TECHNICAL_TOPICS)]
                if intent == "TECHNICAL_ISSUE"
                else None
            )

            event = make_event(
                "chat.signal",
                f"benchmark-chat-{index}",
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

        chat_records.extend(chat_records[:DUPLICATE_COUNT])

        chat_records.extend(
            [
                (
                    f"benchmark-channel-{index}",
                    "invalid-json",
                )
                for index in range(INVALID_COUNT)
            ]
        )

        audience_records = [
            encode(
                make_event(
                    "stream.snapshot",
                    f"snapshot-{channel}-{seconds}",
                    seconds,
                    {
                        "status": "ONLINE",
                        "category_id": "benchmark-category",
                        "viewer_count": viewers + channel,
                        "started_at": "2026-12-15T16:00:00Z",
                    },
                    channel_id=f"benchmark-channel-{channel}",
                    stream_id=f"benchmark-stream-{channel}",
                )
            )
            for channel in range(CHANNEL_COUNT)
            for seconds, viewers in ((0, 100), (30, 200))
        ]

        health_records = [
            encode(
                make_event(
                    "source.health",
                    "benchmark-health-open",
                    0,
                    {
                        "gap_id": "benchmark-gap",
                        "source_session_id": "benchmark-session",
                        "transport": "EVENTSUB",
                        "status": "GAP_OPEN",
                        "reason": "CONNECTION_LOST",
                        "gap_start": timestamp(0),
                        "gap_end": None,
                    },
                    channel_id=None,
                )
            ),
            encode(
                make_event(
                    "source.health",
                    "benchmark-health-closed",
                    30,
                    {
                        "gap_id": "benchmark-gap",
                        "source_session_id": "benchmark-session",
                        "transport": "EVENTSUB",
                        "status": "GAP_CLOSED",
                        "reason": "CONNECTION_LOST",
                        "gap_start": timestamp(0),
                        "gap_end": timestamp(30),
                    },
                    channel_id=None,
                )
            ),
        ]

        publish_started = time.perf_counter()

        publish(spark, bootstrap, chat_topic, chat_records)
        publish(spark, bootstrap, audience_topic, audience_records)
        publish(spark, bootstrap, health_topic, health_records)

        publish_seconds = time.perf_counter() - publish_started

        print("Kafka benchmark publication: PASS")

        mappings = {
            chat_topic: EVENT_TOPICS["chat.signal"],
            audience_topic: EVENT_TOPICS["stream.snapshot"],
            health_topic: EVENT_TOPICS["source.health"],
        }

        def decoded_topic(physical_topic: str) -> DataFrame:
            return decode_kafka_dataframe(
                read_test_source(
                    spark,
                    bootstrap,
                    {
                        physical_topic: mappings[physical_topic],
                    },
                )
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
                )
            ),
            source="synthetic",
        )

        with TemporaryDirectory(dir="/app/checkpoints") as directory:
            root = Path(directory)

            config = StreamingConfig(
                bootstrap_servers=bootstrap,
                source="synthetic",
                checkpoint_root=root / "checkpoints",
            )

            sinks = StreamingSinks(
                chat=parquet_sink(root / "chat"),
                audience=parquet_sink(root / "audience"),
                source_health=parquet_sink(root / "health"),
            )

            processing_seconds = run_pipeline(
                frames,
                sinks,
                config,
                dlq_topic,
            )

            advance_chat = make_event(
                "chat.signal",
                "benchmark-advance-chat",
                181,
                {
                    "intent": "OTHER",
                    "topic": None,
                    "confidence": 0.9,
                    "model_version": "benchmark-model-v1",
                },
            )

            advance_audience = make_event(
                "stream.snapshot",
                "benchmark-advance-audience",
                181,
                {
                    "status": "ONLINE",
                    "category_id": "benchmark-category",
                    "viewer_count": 200,
                    "started_at": "2026-12-15T16:00:00Z",
                },
                stream_id="benchmark-stream-0",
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

            chat_rows = read_output(
                spark,
                root / "chat",
            ).collect()

            audience_rows = read_output(
                spark,
                root / "audience",
            ).collect()

            health_rows = read_output(
                spark,
                root / "health",
            ).collect()

            assert len(chat_rows) == CHANNEL_COUNT
            assert len(audience_rows) == CHANNEL_COUNT

            accepted_messages = sum(row.message_count for row in chat_rows)

            assert accepted_messages == MESSAGE_COUNT

            for row in chat_rows:
                for intent, column in INTENT_COUNT_COLUMNS.items():
                    assert row[column] == expected_counts[(row.channel_id, intent)]

            for row in audience_rows:
                channel = int(row.channel_id.rsplit("-", 1)[1])

                assert row.snapshot_count == 2
                assert row.viewer_avg == 150 + channel

            health_ids = {row.event_id for row in health_rows}

            assert health_ids == {
                "benchmark-health-open",
                "benchmark-health-closed",
            }

            dlq_rows = (
                spark.read.format("kafka")
                .option("kafka.bootstrap.servers", bootstrap)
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

            assert len(dlq_ids) >= INVALID_COUNT

            metrics = {
                "unique_chat_messages": accepted_messages,
                "intentional_duplicates": DUPLICATE_COUNT,
                "unique_dlq_events": len(dlq_ids),
                "chat_windows": len(chat_rows),
                "audience_windows": len(audience_rows),
                "health_transitions": len(health_ids),
                "kafka_publish_seconds": round(publish_seconds, 3),
                "processing_seconds": round(processing_seconds, 3),
                "window_finalization_seconds": round(
                    finalization_seconds,
                    3,
                ),
                "backlog_messages_per_second": round(
                    MESSAGE_COUNT / processing_seconds,
                    2,
                ),
                "container_memory_peak_mib": memory_peak_mib(),
            }

            print("Chat count reconciliation: PASS")
            print("Intent distribution reconciliation: PASS")
            print("Audience reconciliation: PASS")
            print("Source health reconciliation: PASS")
            print("DLQ validation: PASS")
            print("Kafka checkpoint recovery: PASS")

            print("\nBENCHMARK RESULTS")
            print(json.dumps(metrics, indent=2))

            print("Pipeline benchmark: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
