import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from src.streaming.chat_aggregates import aggregate_chat_windows
from src.streaming.event_time import deduplicate_events
from src.streaming.source import EVENT_SCHEMA

BASE_TIME = datetime(2026, 12, 15, 17, 0, 0, tzinfo=UTC)


def make_event(
    event_id: str,
    seconds: int,
    intent: str,
    topic: str | None = None,
    *,
    channel_id: str = "channel-a",
    source: str = "synthetic",
    farewell: bool | None = None,
) -> dict[str, Any]:
    timestamp = (BASE_TIME + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")

    classified = intent != "UNCLASSIFIED"

    return {
        "schema_version": 1,
        "event_id": event_id,
        "event_type": "chat.signal",
        "event_time": timestamp,
        "ingested_at": timestamp,
        "source": source,
        "channel_id": channel_id,
        "stream_id": None,
        "payload": {
            "intent": intent,
            "topic": topic,
            "confidence": 0.95 if classified else None,
            "model_version": "test-model-v1" if classified else None,
            **({"farewell": farewell} if farewell is not None else {}),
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
            raise TimeoutError("Chat aggregation query timed out.")

    finally:
        if query.isActive:
            query.stop()


def main() -> None:
    spark = (
        SparkSession.builder.appName("spark-chat-aggregation-check")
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

            initial_events = [
                make_event("question-1", 0, "QUESTION", farewell=True),
                make_event("request-1", 1, "CONTENT_REQUEST", farewell=False),
                make_event("audio-1", 2, "TECHNICAL_ISSUE", "AUDIO"),
                make_event("video-1", 3, "TECHNICAL_ISSUE", "VIDEO"),
                make_event("connection-1", 4, "TECHNICAL_ISSUE", "CONNECTION"),
                make_event("technical-other-1", 5, "TECHNICAL_ISSUE", "OTHER"),
                make_event("technical-unknown-1", 6, "TECHNICAL_ISSUE"),
                make_event("positive-1", 7, "POSITIVE_FEEDBACK"),
                make_event("negative-1", 8, "NEGATIVE_FEEDBACK"),
                make_event("reaction-1", 9, "REACTION"),
                make_event("other-1", 10, "OTHER"),
                make_event("unknown-1", 11, "UNCLASSIFIED", farewell=True),
                make_event("question-1", 12, "QUESTION", farewell=True),
                make_event(
                    "channel-b-question",
                    20,
                    "QUESTION",
                    channel_id="channel-b",
                ),
                make_event(
                    "twitch-other",
                    21,
                    "OTHER",
                    source="twitch",
                ),
            ]

            write_batch(input_path, 1, initial_events)

            events = spark.readStream.schema(EVENT_SCHEMA).json(str(input_path))

            aggregates = aggregate_chat_windows(deduplicate_events(events))

            run_query(
                aggregates,
                output_path,
                checkpoint,
            )

            write_batch(
                input_path,
                2,
                [
                    make_event("question-out-of-order", 5, "QUESTION"),
                    make_event("question-boundary", 59, "QUESTION"),
                    make_event("reaction-boundary", 60, "REACTION"),
                    make_event(
                        "advance-1",
                        181,
                        "OTHER",
                        channel_id="channel-b",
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
                    make_event(
                        "advance-2",
                        250,
                        "OTHER",
                        channel_id="channel-b",
                    ),
                    make_event("late-after-close", 30, "QUESTION"),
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
                    row.window_start.minute,
                ): row
                for row in rows
            }

            assert len(rows) == 4
            assert len(indexed) == 4

            first = indexed[("synthetic", "channel-a", 0)]

            assert first.message_count == 14
            assert first.classified_count == 13
            assert first.unclassified_count == 1

            assert abs(first.classification_coverage - 13 / 14) < 1e-9

            assert first.question_count == 3
            assert first.content_request_count == 1
            assert first.technical_issue_count == 5
            assert first.positive_feedback_count == 1
            assert first.negative_feedback_count == 1
            assert first.reaction_count == 1
            assert first.other_count == 1

            assert first.technical_audio_count == 1
            assert first.technical_video_count == 1
            assert first.technical_connection_count == 1
            assert first.technical_other_count == 1
            assert first.technical_topic_unclassified_count == 1
            assert first.farewell_count == 2
            assert first.farewell_evaluated_count == 3

            legacy = indexed[("synthetic", "channel-b", 0)]

            assert legacy.farewell_count == 0
            assert legacy.farewell_evaluated_count == 0

            print("Farewell aggregation: PASS")
            print("Farewell deduplication: PASS")
            print("Legacy event compatibility: PASS")

            assert indexed[("synthetic", "channel-b", 0)].message_count == 1

            assert indexed[("twitch", "channel-a", 0)].message_count == 1

            second = indexed[("synthetic", "channel-a", 1)]

            assert second.message_count == 1
            assert second.reaction_count == 1

            for row in rows:
                assert row.window_end - row.window_start == timedelta(minutes=1)

                intent_total = sum(
                    [
                        row.question_count,
                        row.content_request_count,
                        row.technical_issue_count,
                        row.positive_feedback_count,
                        row.negative_feedback_count,
                        row.reaction_count,
                        row.other_count,
                        row.unclassified_count,
                    ]
                )

                technical_total = sum(
                    [
                        row.technical_audio_count,
                        row.technical_video_count,
                        row.technical_connection_count,
                        row.technical_other_count,
                        row.technical_topic_unclassified_count,
                    ]
                )

                assert intent_total == row.message_count
                assert technical_total == row.technical_issue_count

                assert row.classified_count + row.unclassified_count == row.message_count
                assert 0 <= row.farewell_count <= row.farewell_evaluated_count <= row.message_count

            print("One-minute window aggregation: PASS")
            print("All intent categories: PASS")
            print("Technical topic breakdown: PASS")
            print("Classification coverage: PASS")
            print("Channel isolation: PASS")
            print("Source isolation: PASS")
            print("Window boundary handling: PASS")
            print("Deduplication before aggregation: PASS")
            print("Late event exclusion: PASS")
            print("Aggregate reconciliation: PASS")
            print("Finalized windows:", len(rows))
            print("Primary window messages:", first.message_count)
            print("Chat aggregation: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
