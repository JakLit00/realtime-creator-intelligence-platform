import json
import os
from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from src.common.topics import EVENT_TOPICS
from src.common.validation import validate_event
from src.streaming.dlq import build_dlq_records
from src.streaming.source import decode_kafka_dataframe


def encode(event: dict[str, Any]) -> bytes:
    return json.dumps(event).encode("utf-8")


def publish_dlq(
    records: DataFrame,
    bootstrap: str,
    topic: str,
    checkpoint: Path,
) -> None:
    query = (
        records.writeStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap)
        .option("topic", topic)
        .option("kafka.acks", "all")
        .option("kafka.enable.idempotence", "true")
        .option("checkpointLocation", str(checkpoint))
        .outputMode("append")
        .trigger(availableNow=True)
        .start()
    )

    try:
        if not query.awaitTermination(120):
            raise TimeoutError("DLQ streaming query timed out.")

    finally:
        if query.isActive:
            query.stop()


def main() -> None:
    topic = os.environ["SPARK_SMOKE_TOPIC"]
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

    if not topic.startswith("creator.smoke.dlq."):
        raise ValueError("Invalid smoke test topic.")

    spark = (
        SparkSession.builder.appName("spark-dlq-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        chat = {
            "schema_version": 1,
            "event_id": "test-event-001",
            "event_type": "chat.signal",
            "event_time": "2026-12-15T17:00:00Z",
            "ingested_at": "2026-12-15T17:00:01Z",
            "source": "synthetic",
            "channel_id": "channel-001",
            "stream_id": None,
            "payload": {
                "intent": "QUESTION",
                "topic": None,
                "confidence": 0.9,
                "model_version": "test-model-v1",
            },
        }

        sensitive_content = "synthetic-private-message"

        invalid_version = {
            **chat,
            "schema_version": 2,
        }

        invalid_timestamp = {
            **chat,
            "event_time": "2026-12-15T17:01:00Z",
        }

        cases = [
            (b"channel-001", encode(chat)),
            (b"channel-001", sensitive_content.encode("utf-8")),
            (b"wrong-key", encode(chat)),
            (b"channel-001", encode(invalid_version)),
            (b"channel-001", encode(invalid_timestamp)),
        ]

        observed_at = datetime(2026, 12, 15, 17, 0, 1, tzinfo=UTC)

        fixtures = spark.createDataFrame(
            [
                (
                    EVENT_TOPICS["chat.signal"],
                    key,
                    value,
                    0,
                    offset,
                    observed_at,
                )
                for offset, (key, value) in enumerate(cases)
            ],
            schema=(
                "topic STRING, key BINARY, value BINARY, "
                "partition INT, offset BIGINT, timestamp TIMESTAMP"
            ),
        )

        with TemporaryDirectory(dir="/app/checkpoints") as directory:
            root = Path(directory)
            input_path = root / "input"

            fixtures.coalesce(1).write.parquet(str(input_path))

            stream = spark.readStream.schema(fixtures.schema).parquet(str(input_path))

            decoded = decode_kafka_dataframe(stream)

            records = build_dlq_records(
                decoded,
                source="synthetic",
            )

            publish_dlq(
                records,
                bootstrap,
                topic,
                root / "checkpoint-1",
            )

            print("DLQ Kafka publication: PASS")

            publish_dlq(
                records,
                bootstrap,
                topic,
                root / "checkpoint-replay",
            )

            result = (
                spark.read.format("kafka")
                .option("kafka.bootstrap.servers", bootstrap)
                .option("subscribe", topic)
                .option("startingOffsets", "earliest")
                .option("endingOffsets", "latest")
                .load()
                .selectExpr(
                    "CAST(key AS STRING) AS key",
                    "CAST(value AS STRING) AS value",
                )
            )

            rows = result.collect()

            expected_errors = {
                1: "DESERIALIZATION_FAILED",
                2: "INVALID_SCHEMA",
                3: "UNSUPPORTED_SCHEMA_VERSION",
                4: "INVALID_TIMESTAMP",
            }

            offsets = set()
            keys = Counter()

            for row in rows:
                event = json.loads(row.value)

                validate_event(
                    event,
                    expected_event_type="dead.letter",
                )

                payload = event["payload"]
                offset = payload["kafka_offset"]

                assert offset in expected_errors
                assert payload["error_code"] == expected_errors[offset]
                assert payload["kafka_partition"] == 0
                assert payload["kafka_topic"] == EVENT_TOPICS["chat.signal"]
                assert payload["component"] == "STREAMING"
                assert payload["original_event_id"] is None
                assert payload["original_event_type"] == "chat.signal"
                assert event["channel_id"] is None
                assert row.key == event["event_id"]
                assert sensitive_content not in row.value

                offsets.add(offset)
                keys[row.key] += 1

            assert offsets == set(expected_errors)
            assert len(keys) == 4
            assert all(count >= 2 for count in keys.values())

            print("DLQ contract validation: PASS")
            print("Valid event exclusion: PASS")
            print("Error code preservation: PASS")
            print("Kafka metadata preservation: PASS")
            print("Sensitive payload exclusion: PASS")
            print("Deterministic replay identity: PASS")
            print("Unique DLQ events:", len(keys))
            print("Total DLQ records:", len(rows))
            print("DLQ integration: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
