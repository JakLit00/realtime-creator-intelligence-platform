import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from src.streaming.source import EVENT_SCHEMA
from src.streaming.source_health import project_source_health

BASE_TIME = datetime(2026, 12, 15, 17, 0, 0, tzinfo=UTC)


def timestamp(seconds: float) -> str:
    return (
        (BASE_TIME + timedelta(seconds=seconds))
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def make_health(
    event_id: str,
    gap_id: str,
    event_seconds: float,
    gap_start_seconds: float,
    gap_end_seconds: float | None = None,
    *,
    session_id: str = "session-a",
    transport: str = "EVENTSUB",
    reason: str = "CONNECTION_LOST",
) -> dict[str, Any]:
    closed = gap_end_seconds is not None

    return {
        "schema_version": 1,
        "event_id": event_id,
        "event_type": "source.health",
        "event_time": timestamp(event_seconds),
        "ingested_at": timestamp(event_seconds),
        "source": "synthetic",
        "channel_id": None,
        "stream_id": None,
        "payload": {
            "gap_id": gap_id,
            "source_session_id": session_id,
            "transport": transport,
            "status": "GAP_CLOSED" if closed else "GAP_OPEN",
            "reason": reason,
            "gap_start": timestamp(gap_start_seconds),
            "gap_end": (timestamp(gap_end_seconds) if closed else None),
        },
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
    health: DataFrame,
    output: Path,
    checkpoint: Path,
) -> None:
    query = (
        health.writeStream.format("parquet")
        .outputMode("append")
        .option("path", str(output))
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start()
    )

    try:
        if not query.awaitTermination(120):
            raise TimeoutError("Source health query timed out.")

    finally:
        if query.isActive:
            query.stop()


def main() -> None:
    spark = (
        SparkSession.builder.appName("spark-source-health-check")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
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

            closed_gap = make_health(
                "closed-a",
                "gap-a",
                300.5,
                0,
                300.5,
            )

            open_gap = make_health(
                "open-b",
                "gap-b",
                600,
                600,
                session_id="session-b",
                transport="HELIX",
                reason="RATE_LIMITED",
            )

            write_batch(
                input_path,
                1,
                [
                    closed_gap,
                    open_gap,
                ],
            )

            events = spark.readStream.schema(EVENT_SCHEMA).json(str(input_path))

            health = project_source_health(events)

            run_query(
                health,
                output_path,
                checkpoint,
            )

            first_rows = spark.read.parquet(str(output_path)).collect()

            indexed = {row.event_id: row for row in first_rows}

            assert len(first_rows) == 2

            assert indexed["closed-a"].status == "GAP_CLOSED"
            assert indexed["closed-a"].gap_duration_us == 300_500_000

            assert indexed["open-b"].status == "GAP_OPEN"
            assert indexed["open-b"].gap_end is None
            assert indexed["open-b"].gap_duration_us is None

            assert indexed["open-b"].transport == "HELIX"
            assert indexed["open-b"].reason == "RATE_LIMITED"

            print("Closed gap duration: PASS")
            print("Open gap handling: PASS")
            print("Source transport and reason: PASS")
            print("Immediate transition output: PASS")

            delayed_open = make_health(
                "open-a",
                "gap-a",
                0,
                0,
            )

            zero_duration = make_health(
                "closed-c",
                "gap-c",
                610,
                610,
                610,
            )

            chat_event = {
                "schema_version": 1,
                "event_id": "chat-1",
                "event_type": "chat.signal",
                "event_time": timestamp(620),
                "ingested_at": timestamp(620),
                "source": "synthetic",
                "channel_id": "channel-a",
                "stream_id": None,
                "payload": {
                    "intent": "QUESTION",
                    "topic": None,
                    "confidence": 0.9,
                    "model_version": "test-model-v1",
                },
            }

            write_batch(
                input_path,
                2,
                [
                    delayed_open,
                    closed_gap,
                    zero_duration,
                    chat_event,
                ],
            )

            run_query(
                health,
                output_path,
                checkpoint,
            )

            rows = spark.read.parquet(str(output_path)).collect()

            assert len(rows) == 5

            indexed = {row.event_id: row for row in rows}

            assert indexed["open-a"].status == "GAP_OPEN"
            assert indexed["open-a"].gap_id == indexed["closed-a"].gap_id

            assert indexed["open-a"].source_session_id == indexed["closed-a"].source_session_id

            assert indexed["closed-c"].gap_duration_us == 0
            assert "chat-1" not in indexed

            duplicated_transitions = sum(row.event_id == "closed-a" for row in rows)

            assert duplicated_transitions == 2

            assert len(indexed) == 4

            print("Delayed health event preservation: PASS")
            print("Out-of-order gap transitions: PASS")
            print("Gap identity consistency: PASS")
            print("Zero-duration gap handling: PASS")
            print("Non-health event exclusion: PASS")
            print("Duplicate transition preservation: PASS")
            print("Checkpoint recovery: PASS")
            print("Output transitions:", len(rows))
            print("Unique transition IDs:", len(indexed))
            print("Source health processing: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
