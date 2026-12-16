import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from src.common.topics import EVENT_TOPICS, event_partition_key
from src.common.validation import validate_event
from src.streaming.pipeline import (
    CHECKPOINT_NAMES,
    BatchSink,
    StreamingConfig,
    StreamingFrames,
    StreamingSinks,
    build_streaming_frames,
    project_pipeline_frames,
    start_pipeline,
    stop_queries,
)
from src.streaming.source import decode_kafka_dataframe

BASE_TIME = datetime(2026, 12, 15, 17, 0, 0, tzinfo=UTC)

RAW_SCHEMA = (
    "topic STRING, key BINARY, value BINARY, partition INT, offset BIGINT, timestamp TIMESTAMP"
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
        "channel_id": "channel-a",
        "stream_id": "stream-a",
        "payload": payload,
    }

    event.update(overrides)

    validate_event(event)

    return event


def to_record(
    event: dict[str, Any],
    offset: int,
) -> tuple:
    return (
        EVENT_TOPICS[event["event_type"]],
        event_partition_key(event).encode("utf-8"),
        json.dumps(event).encode("utf-8"),
        0,
        offset,
        BASE_TIME,
    )


def parquet_sink(directory: Path) -> BatchSink:
    def write_batch(
        batch: DataFrame,
        batch_id: int,
    ) -> None:
        target = directory / f"batch-{batch_id:08d}"

        batch.write.mode("overwrite").parquet(str(target))

    return write_batch


def run_pipeline(
    frames: StreamingFrames,
    sinks: StreamingSinks,
    config: StreamingConfig,
    topic: str,
) -> None:
    queries = start_pipeline(
        frames,
        sinks,
        config,
        available_now=True,
        dlq_topic=topic,
    )

    try:
        assert len(queries) == 4

        for query in queries:
            if not query.awaitTermination(180):
                raise TimeoutError(f"Query timed out: {query.name}")

    finally:
        stop_queries(queries)


def read_output(
    spark: SparkSession,
    path: Path,
) -> DataFrame:
    return spark.read.option("recursiveFileLookup", "true").parquet(str(path))


def main() -> None:
    topic = os.environ["SPARK_SMOKE_TOPIC"]

    if not topic.startswith("creator.smoke.pipeline."):
        raise ValueError("Invalid smoke test topic.")

    spark = (
        SparkSession.builder.appName("spark-pipeline-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    chat_payload = {
        "intent": "QUESTION",
        "topic": None,
        "confidence": 0.9,
        "model_version": "test-model-v1",
    }

    snapshot_payload = {
        "status": "ONLINE",
        "category_id": "category-a",
        "viewer_count": 100,
        "started_at": "2026-12-15T16:00:00Z",
    }

    health_payload = {
        "gap_id": "gap-a",
        "source_session_id": "session-a",
        "transport": "EVENTSUB",
        "status": "GAP_OPEN",
        "reason": "CONNECTION_LOST",
        "gap_start": timestamp(0),
        "gap_end": None,
    }

    try:
        with TemporaryDirectory(dir="/app/checkpoints") as directory:
            root = Path(directory)
            input_path = root / "input"

            config = StreamingConfig(
                bootstrap_servers=os.environ["KAFKA_BOOTSTRAP_SERVERS"],
                source="synthetic",
                checkpoint_root=root / "checkpoints",
            )

            production_frames = build_streaming_frames(
                spark,
                config,
            )

            assert all(
                frame.isStreaming
                for frame in (
                    production_frames.chat,
                    production_frames.audience,
                    production_frames.source_health,
                    production_frames.dlq,
                )
            )

            print("Kafka pipeline query plans: PASS")

            first_batch = [
                to_record(
                    make_event(
                        "chat.signal",
                        "chat-1",
                        0,
                        chat_payload,
                    ),
                    0,
                ),
                to_record(
                    make_event(
                        "stream.snapshot",
                        "snapshot-1",
                        0,
                        snapshot_payload,
                    ),
                    0,
                ),
                to_record(
                    make_event(
                        "source.health",
                        "health-open",
                        0,
                        health_payload,
                        channel_id=None,
                        stream_id=None,
                    ),
                    0,
                ),
                (
                    EVENT_TOPICS["chat.signal"],
                    b"channel-a",
                    b"invalid-json",
                    0,
                    1,
                    BASE_TIME,
                ),
            ]

            spark.createDataFrame(
                first_batch,
                RAW_SCHEMA,
            ).coalesce(1).write.parquet(str(input_path))

            records = spark.readStream.schema(RAW_SCHEMA).parquet(str(input_path))

            decoded = decode_kafka_dataframe(records)

            frames = project_pipeline_frames(
                decoded,
                decoded,
                decoded,
                decoded,
                source="synthetic",
            )

            sinks = StreamingSinks(
                chat=parquet_sink(root / "chat"),
                audience=parquet_sink(root / "audience"),
                source_health=parquet_sink(root / "health"),
            )

            run_pipeline(frames, sinks, config, topic)

            print("Four streaming queries: PASS")

            second_batch = [
                to_record(
                    make_event(
                        "chat.signal",
                        "chat-2",
                        181,
                        chat_payload,
                    ),
                    2,
                ),
                to_record(
                    make_event(
                        "stream.snapshot",
                        "snapshot-2",
                        181,
                        snapshot_payload,
                    ),
                    1,
                ),
                to_record(
                    make_event(
                        "source.health",
                        "health-closed",
                        60,
                        {
                            **health_payload,
                            "status": "GAP_CLOSED",
                            "gap_end": timestamp(60),
                        },
                        channel_id=None,
                        stream_id=None,
                    ),
                    1,
                ),
            ]

            (
                spark.createDataFrame(second_batch, RAW_SCHEMA)
                .coalesce(1)
                .write.mode("append")
                .parquet(str(input_path))
            )

            run_pipeline(frames, sinks, config, topic)

            chat = read_output(spark, root / "chat").collect()
            audience = read_output(spark, root / "audience").collect()
            health = read_output(spark, root / "health").collect()

            assert len(chat) == 1
            assert chat[0].message_count == 1
            assert chat[0].question_count == 1

            assert len(audience) == 1
            assert audience[0].viewer_avg == 100.0

            health_by_id = {row.event_id: row for row in health}

            assert len(health) == 2

            assert health_by_id["health-closed"].gap_duration_us == 60_000_000

            dlq_rows = (
                spark.read.format("kafka")
                .option(
                    "kafka.bootstrap.servers",
                    config.bootstrap_servers,
                )
                .option("subscribe", topic)
                .option("startingOffsets", "earliest")
                .option("endingOffsets", "latest")
                .load()
                .selectExpr("CAST(value AS STRING) AS value")
                .collect()
            )

            dlq_events = [json.loads(row.value) for row in dlq_rows]

            for event in dlq_events:
                validate_event(
                    event,
                    expected_event_type="dead.letter",
                )

                assert event["payload"]["error_code"] == "DESERIALIZATION_FAILED"

            assert len({event["event_id"] for event in dlq_events}) == 1

            for name in CHECKPOINT_NAMES:
                assert config.checkpoint_path(name).is_dir()

            assert not spark.streams.active

            print("Chat pipeline: PASS")
            print("Audience pipeline: PASS")
            print("Source health pipeline: PASS")
            print("DLQ pipeline: PASS")
            print("Independent checkpoints: PASS")
            print("Multi-query checkpoint recovery: PASS")
            print("Streaming query shutdown: PASS")
            print("Pipeline integration: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
