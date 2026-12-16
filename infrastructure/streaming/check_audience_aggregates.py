import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from src.streaming.audience_aggregates import aggregate_audience_windows
from src.streaming.event_time import deduplicate_events
from src.streaming.source import EVENT_SCHEMA

BASE_TIME = datetime(2026, 12, 15, 17, 0, 0, tzinfo=UTC)


def make_snapshot(
    event_id: str,
    seconds: int,
    viewer_count: int | None,
    *,
    channel_id: str = "channel-a",
    stream_id: str | None = "stream-a",
    category_id: str | None = "category-1",
    source: str = "synthetic",
) -> dict[str, Any]:
    timestamp = (BASE_TIME + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")

    online = stream_id is not None

    return {
        "schema_version": 1,
        "event_id": event_id,
        "event_type": "stream.snapshot",
        "event_time": timestamp,
        "ingested_at": timestamp,
        "source": source,
        "channel_id": channel_id,
        "stream_id": stream_id,
        "payload": {
            "status": "ONLINE" if online else "OFFLINE",
            "category_id": category_id if online else None,
            "viewer_count": viewer_count if online else None,
            "started_at": "2026-12-15T16:00:00Z" if online else None,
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
    aggregates: DataFrame,
    output: Path,
    checkpoint: Path,
) -> None:
    query = (
        aggregates.writeStream.format("parquet")
        .outputMode("append")
        .option("path", str(output))
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start()
    )

    try:
        if not query.awaitTermination(120):
            raise TimeoutError("Audience aggregation query timed out.")

    finally:
        if query.isActive:
            query.stop()


def main() -> None:
    spark = (
        SparkSession.builder.appName("spark-audience-aggregation-check")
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

            write_batch(
                input_path,
                1,
                [
                    make_snapshot("snapshot-1", 0, 100),
                    make_snapshot(
                        "snapshot-2",
                        30,
                        200,
                        category_id="category-2",
                    ),
                    make_snapshot(
                        "snapshot-2",
                        30,
                        200,
                        category_id="category-2",
                    ),
                    make_snapshot(
                        "channel-b-snapshot",
                        15,
                        0,
                        channel_id="channel-b",
                        stream_id="stream-b",
                    ),
                    make_snapshot(
                        "twitch-snapshot",
                        20,
                        900,
                        source="twitch",
                    ),
                    make_snapshot(
                        "another-stream",
                        40,
                        60,
                        stream_id="stream-c",
                    ),
                    make_snapshot(
                        "offline-snapshot",
                        50,
                        None,
                        stream_id=None,
                    ),
                ],
            )

            events = spark.readStream.schema(EVENT_SCHEMA).json(str(input_path))

            aggregates = aggregate_audience_windows(deduplicate_events(events))

            run_query(
                aggregates,
                output_path,
                checkpoint,
            )

            write_batch(
                input_path,
                2,
                [
                    make_snapshot("out-of-order", 10, 150),
                    make_snapshot(
                        "snapshot-end",
                        59,
                        250,
                        category_id="category-3",
                    ),
                    make_snapshot(
                        "snapshot-z",
                        59,
                        260,
                        category_id="category-4",
                    ),
                    make_snapshot("next-window", 60, 300),
                    make_snapshot(
                        "advance-1",
                        181,
                        80,
                        channel_id="channel-b",
                        stream_id="stream-b",
                    ),
                ],
            )

            run_query(
                aggregates,
                output_path,
                checkpoint,
            )

            write_batch(
                input_path,
                3,
                [
                    make_snapshot(
                        "advance-2",
                        250,
                        85,
                        channel_id="channel-b",
                        stream_id="stream-b",
                    ),
                    make_snapshot("too-late", 20, 999),
                ],
            )

            run_query(
                aggregates,
                output_path,
                checkpoint,
            )

            rows = spark.read.parquet(str(output_path)).collect()

            indexed = {
                (
                    row.source,
                    row.channel_id,
                    row.stream_id,
                    row.window_start.minute,
                ): row
                for row in rows
            }

            assert len(rows) == 6
            assert len(indexed) == 6

            primary = indexed[("synthetic", "channel-a", "stream-a", 0)]

            assert primary.snapshot_count == 5
            assert primary.viewer_sample_count == 5
            assert primary.viewer_avg == 192.0
            assert primary.viewer_min == 100
            assert primary.viewer_max == 260
            assert primary.viewer_latest == 260
            assert primary.category_id == "category-4"
            assert primary.status == "ONLINE"

            assert (primary.last_observed_at - primary.first_observed_at) == timedelta(seconds=59)

            next_window = indexed[("synthetic", "channel-a", "stream-a", 1)]

            assert next_window.snapshot_count == 1
            assert next_window.viewer_avg == 300.0

            zero_viewers = indexed[("synthetic", "channel-b", "stream-b", 0)]

            assert zero_viewers.viewer_sample_count == 1
            assert zero_viewers.viewer_avg == 0.0
            assert zero_viewers.status == "ONLINE"

            offline = indexed[("synthetic", "channel-a", None, 0)]

            assert offline.status == "OFFLINE"
            assert offline.snapshot_count == 1
            assert offline.viewer_sample_count == 0
            assert offline.viewer_avg is None
            assert offline.viewer_min is None
            assert offline.viewer_max is None
            assert offline.viewer_latest is None

            assert indexed[("twitch", "channel-a", "stream-a", 0)].viewer_avg == 900.0

            assert indexed[("synthetic", "channel-a", "stream-c", 0)].viewer_avg == 60.0

            print("Audience window aggregation: PASS")
            print("Viewer statistics: PASS")
            print("Deterministic latest observation: PASS")
            print("Category change handling: PASS")
            print("Zero viewers handling: PASS")
            print("Offline snapshot handling: PASS")
            print("Channel and stream isolation: PASS")
            print("Source isolation: PASS")
            print("Deduplication before aggregation: PASS")
            print("Late event exclusion: PASS")
            print("Finalized windows:", len(rows))
            print("Primary snapshot count:", primary.snapshot_count)
            print("Primary average viewers:", primary.viewer_avg)
            print("Audience aggregation: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
