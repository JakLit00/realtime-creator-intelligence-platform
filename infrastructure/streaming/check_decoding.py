import json
import os
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark.sql import SparkSession

from src.common.topics import EVENT_TOPICS
from src.streaming.source import decode_kafka_dataframe, read_kafka_source


def make_event(
    event_type: str,
    payload: dict[str, Any],
    **overrides: Any,
) -> dict[str, Any]:
    event = {
        "schema_version": 1,
        "event_id": "test-event-001",
        "event_type": event_type,
        "event_time": "2026-12-15T17:00:00.123456Z",
        "ingested_at": "2026-12-15T17:00:01Z",
        "source": "synthetic",
        "channel_id": "channel-001",
        "stream_id": "stream-001",
        "payload": payload,
    }

    event.update(overrides)

    return event


def encode(event: dict[str, Any]) -> bytes:
    return json.dumps(event).encode("utf-8")


def main() -> None:
    spark = (
        SparkSession.builder.appName("spark-decoding-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        kafka_source = read_kafka_source(
            spark,
            os.environ["KAFKA_BOOTSTRAP_SERVERS"],
        )

        assert kafka_source.isStreaming
        assert decode_kafka_dataframe(kafka_source).isStreaming

        print("Kafka source configuration: PASS")

        chat = make_event(
            "chat.signal",
            {
                "intent": "TECHNICAL_ISSUE",
                "topic": "AUDIO",
                "confidence": 0.94,
                "model_version": "test-model-v1",
                "farewell": True,
            },
        )

        snapshot = make_event(
            "stream.snapshot",
            {
                "status": "ONLINE",
                "category_id": "category-001",
                "viewer_count": 1500,
                "started_at": "2026-12-15T16:00:00Z",
            },
            event_id="test-event-002",
        )

        health = make_event(
            "source.health",
            {
                "gap_id": "gap-001",
                "source_session_id": "session-001",
                "transport": "SYNTHETIC",
                "status": "GAP_OPEN",
                "reason": "CONNECTION_LOST",
                "gap_start": "2026-12-15T16:59:00Z",
                "gap_end": None,
            },
            event_id="test-event-003",
            channel_id=None,
            stream_id=None,
        )

        invalid_version = {
            **chat,
            "schema_version": 2,
        }

        sensitive_content = "synthetic-private-message"

        invalid_payload = {
            **chat,
            "payload": {
                **chat["payload"],
                "message": sensitive_content,
            },
        }

        chat_topic = EVENT_TOPICS["chat.signal"]

        cases = [
            (chat_topic, b"channel-001", encode(chat)),
            (
                EVENT_TOPICS["stream.snapshot"],
                b"channel-001",
                encode(snapshot),
            ),
            (
                EVENT_TOPICS["source.health"],
                b"session-001",
                encode(health),
            ),
            (chat_topic, b"channel-001", b"invalid-json"),
            (chat_topic, b"wrong-key", encode(chat)),
            (chat_topic, b"channel-001", encode(invalid_version)),
            (chat_topic, b"channel-001", encode(invalid_payload)),
        ]

        observed_at = datetime(2026, 12, 15, 17, 0, 1, tzinfo=UTC)

        fixtures = spark.createDataFrame(
            [
                (topic, key, value, 0, offset, observed_at)
                for offset, (topic, key, value) in enumerate(cases)
            ],
            schema=(
                "topic STRING, key BINARY, value BINARY, "
                "partition INT, offset BIGINT, timestamp TIMESTAMP"
            ),
        )

        with TemporaryDirectory(dir="/app/checkpoints") as directory:
            root = Path(directory)
            input_path = root / "input"
            output_path = root / "output"
            checkpoint = root / "checkpoint"

            fixtures.coalesce(1).write.parquet(str(input_path))

            stream = spark.readStream.schema(fixtures.schema).parquet(str(input_path))

            decoded = decode_kafka_dataframe(stream)

            query = (
                decoded.writeStream.format("parquet")
                .outputMode("append")
                .option("path", str(output_path))
                .option("checkpointLocation", str(checkpoint))
                .trigger(availableNow=True)
                .start()
            )

            try:
                if not query.awaitTermination(120):
                    raise TimeoutError("Decoding query timed out.")
            finally:
                if query.isActive:
                    query.stop()

            result = spark.read.parquet(str(output_path))
            rows = {row.kafka_offset: row for row in result.collect()}

            assert len(rows) == 7

            for offset in range(3):
                assert rows[offset].event is not None
                assert rows[offset].error_code is None

            assert rows[0].event.event_time.microsecond == 123456
            assert rows[0].event.payload.intent == "TECHNICAL_ISSUE"
            assert rows[0].event.payload.confidence == 0.94
            assert rows[0].event.payload.farewell is True
            assert rows[1].event.payload.farewell is None
            assert rows[2].event.payload.farewell is None

            print("Farewell signal decoding: PASS")
            assert rows[1].event.payload.viewer_count == 1500
            assert rows[1].event.payload.started_at is not None
            assert rows[2].event.payload.gap_start is not None
            assert rows[2].event.payload.gap_end is None

            expected_errors = {
                3: "DESERIALIZATION_FAILED",
                4: "INVALID_SCHEMA",
                5: "UNSUPPORTED_SCHEMA_VERSION",
                6: "INVALID_SCHEMA",
            }

            for offset, error_code in expected_errors.items():
                assert rows[offset].event is None
                assert rows[offset].error_code == error_code

            assert set(result.columns) == {
                "kafka_topic",
                "kafka_partition",
                "kafka_offset",
                "kafka_timestamp",
                "event",
                "error_code",
            }

            assert sensitive_content not in repr(rows)

            print("Structured Streaming decoder: PASS")
            print("Chat signal validation: PASS")
            print("Stream snapshot validation: PASS")
            print("Source health validation: PASS")
            print("Timestamp precision: PASS")
            print("Invalid event isolation: PASS")
            print("Raw payload exclusion: PASS")
            print("Accepted records: 3")
            print("Rejected records: 4")
            print("Spark decoding integration: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
