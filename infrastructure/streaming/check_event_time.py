import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import types as T

from src.common.topics import EVENT_TOPICS
from src.streaming.event_time import (
    deduplicate_events,
    select_rejected_events,
    select_valid_events,
)
from src.streaming.source import EVENT_SCHEMA

BASE_TIME = datetime(2026, 12, 15, 17, 0, 0, tzinfo=UTC)

INPUT_SCHEMA = T.StructType(
    [
        T.StructField("kafka_topic", T.StringType()),
        T.StructField("kafka_partition", T.IntegerType()),
        T.StructField("kafka_offset", T.LongType()),
        T.StructField("kafka_timestamp", T.TimestampType()),
        T.StructField("event", EVENT_SCHEMA),
        T.StructField("error_code", T.StringType()),
    ]
)


def make_record(
    offset: int,
    event_id: str,
    seconds: int,
    *,
    source: str = "synthetic",
    event_type: str = "chat.signal",
) -> dict[str, Any]:
    timestamp = (BASE_TIME + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")

    if event_type == "stream.snapshot":
        payload = {
            "status": "ONLINE",
            "category_id": "category-001",
            "viewer_count": 1500,
            "started_at": "2026-12-15T16:00:00Z",
        }
    else:
        payload = {
            "intent": "QUESTION",
            "topic": None,
            "confidence": 0.95,
            "model_version": "test-model-v1",
        }

    return {
        "kafka_topic": EVENT_TOPICS[event_type],
        "kafka_partition": 0,
        "kafka_offset": offset,
        "kafka_timestamp": timestamp,
        "event": {
            "schema_version": 1,
            "event_id": event_id,
            "event_type": event_type,
            "event_time": timestamp,
            "ingested_at": timestamp,
            "source": source,
            "channel_id": "channel-001",
            "stream_id": "stream-001",
            "payload": payload,
        },
        "error_code": None,
    }


def write_batch(
    directory: Path,
    batch_number: int,
    records: list[dict[str, Any]],
) -> None:
    path = directory / f"batch_{batch_number}.json"

    path.write_text(
        "".join(json.dumps(record) + "\n" for record in records),
        encoding="utf-8",
    )


def run_query(
    events: DataFrame,
    output: Path,
    checkpoint: Path,
) -> tuple[int, int, int]:
    query = (
        events.writeStream.format("parquet")
        .outputMode("append")
        .option("path", str(output))
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start()
    )

    try:
        if not query.awaitTermination(120):
            raise TimeoutError("Event-time query timed out.")

        operators = [
            operator for progress in query.recentProgress for operator in progress.stateOperators
        ]

        duplicates = sum(
            operator.customMetrics.get(
                "numDroppedDuplicateRows",
                0,
            )
            for operator in operators
        )

        late_records = sum(operator.numRowsDroppedByWatermark for operator in operators)

        removed_states = sum(operator.numRowsRemoved for operator in operators)

        return duplicates, late_records, removed_states

    finally:
        if query.isActive:
            query.stop()


def main() -> None:
    spark = (
        SparkSession.builder.appName("spark-event-time-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.sql.streaming.noDataMicroBatches.enabled", "true")
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("ERROR")

    try:
        with TemporaryDirectory(dir="/app/checkpoints") as directory:
            root = Path(directory)
            input_path = root / "input"
            output_path = root / "output"
            checkpoint = root / "checkpoint"

            input_path.mkdir()

            rejected = make_record(4, "invalid", 0)
            rejected["event"] = None
            rejected["error_code"] = "INVALID_SCHEMA"

            write_batch(
                input_path,
                1,
                [
                    make_record(0, "msg-a", 0),
                    make_record(1, "msg-a", 0),
                    make_record(2, "msg-a", 0, source="twitch"),
                    make_record(
                        3,
                        "msg-a",
                        0,
                        event_type="stream.snapshot",
                    ),
                    rejected,
                ],
            )

            decoded = spark.readStream.schema(INPUT_SCHEMA).json(str(input_path))

            events = select_valid_events(decoded)
            unique_events = deduplicate_events(events)

            metrics_1 = run_query(
                unique_events,
                output_path,
                checkpoint,
            )

            assert spark.read.parquet(str(output_path)).count() == 3

            rejected_rows = select_rejected_events(
                spark.read.schema(INPUT_SCHEMA).json(str(input_path))
            ).collect()

            assert len(rejected_rows) == 1
            assert rejected_rows[0].error_code == "INVALID_SCHEMA"
            assert rejected_rows[0].kafka_offset == 4

            print("Invalid event separation: PASS")
            print("Same-batch deduplication: PASS")
            print("Composite event identity: PASS")

            write_batch(
                input_path,
                2,
                [
                    make_record(5, "msg-a", 1),
                    make_record(6, "out-of-order", -30),
                    make_record(7, "advance", 300),
                ],
            )

            metrics_2 = run_query(
                unique_events,
                output_path,
                checkpoint,
            )

            assert spark.read.parquet(str(output_path)).count() == 5

            print("Cross-batch deduplication: PASS")
            print("Checkpoint state recovery: PASS")

            write_batch(
                input_path,
                3,
                [
                    make_record(8, "too-late", 60),
                    make_record(9, "fresh", 310),
                    make_record(10, "advance", 301),
                ],
            )

            metrics_3 = run_query(
                unique_events,
                output_path,
                checkpoint,
            )

            result = spark.read.parquet(str(output_path))

            identities = [(row.source, row.event_type, row.event_id) for row in result.collect()]

            assert len(identities) == 6
            assert len(set(identities)) == 6

            event_ids = {identity[2] for identity in identities}

            assert event_ids == {
                "msg-a",
                "out-of-order",
                "advance",
                "fresh",
            }

            duplicates = metrics_1[0] + metrics_2[0] + metrics_3[0]

            late_records = metrics_1[1] + metrics_2[1] + metrics_3[1]

            removed_states = metrics_1[2] + metrics_2[2] + metrics_3[2]

            assert duplicates == 3
            assert late_records == 1
            assert removed_states > 0

            print("Out-of-order event acceptance: PASS")
            print("Late event rejection: PASS")
            print("State eviction: PASS")
            print("Final accepted records:", len(identities))
            print("Dropped duplicates:", duplicates)
            print("Dropped late records:", late_records)
            print("Removed state entries:", removed_states)
            print("Event-time processing: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
