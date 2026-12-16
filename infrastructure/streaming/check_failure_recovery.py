import json
import os
from datetime import UTC, datetime, timedelta
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.errors import StreamingQueryException
from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F

from src.common.topics import EVENT_TOPICS
from src.streaming.chat_aggregates import aggregate_chat_windows
from src.streaming.event_time import (
    deduplicate_events,
    select_valid_events,
)
from src.streaming.pipeline import BatchSink
from src.streaming.source import decode_kafka_dataframe

BASE_TIME = datetime(2026, 12, 15, 17, 0, 0, tzinfo=UTC)

FAILURE_MARKER = "INJECTED_POST_WRITE_FAILURE"


def make_record(
    event_id: str,
    seconds: int,
    intent: str,
) -> tuple[str, str]:
    timestamp = (BASE_TIME + timedelta(seconds=seconds)).isoformat().replace("+00:00", "Z")

    event = {
        "schema_version": 1,
        "event_id": event_id,
        "event_type": "chat.signal",
        "event_time": timestamp,
        "ingested_at": timestamp,
        "source": "synthetic",
        "channel_id": "recovery-channel",
        "stream_id": None,
        "payload": {
            "intent": intent,
            "topic": None,
            "confidence": 0.9,
            "model_version": "recovery-model-v1",
        },
    }

    return "recovery-channel", json.dumps(event)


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


def make_sink(
    directory: Path,
    processed_batches: list[int],
    failed_batches: list[int],
    *,
    inject_failure: bool,
) -> BatchSink:
    def write_batch(
        batch: DataFrame,
        batch_id: int,
    ) -> None:
        target = directory / f"batch-{batch_id:08d}"

        batch.write.mode("overwrite").parquet(str(target))

        processed_batches.append(batch_id)

        if inject_failure:
            written_rows = batch.sparkSession.read.parquet(str(target)).count()

            if written_rows > 0:
                failed_batches.append(batch_id)

                raise RuntimeError(FAILURE_MARKER)

    return write_batch


def run_query(
    aggregates: DataFrame,
    sink: BatchSink,
    checkpoint: Path,
    *,
    expect_failure: bool = False,
) -> None:
    query = (
        aggregates.writeStream.foreachBatch(sink)
        .outputMode("append")
        .option("checkpointLocation", str(checkpoint))
        .trigger(availableNow=True)
        .start()
    )

    try:
        try:
            if not query.awaitTermination(180):
                raise TimeoutError("Recovery query timed out.")

        except StreamingQueryException as error:
            if not expect_failure or FAILURE_MARKER not in str(error):
                raise

            print("Controlled post-write failure: PASS")

        else:
            if expect_failure:
                raise AssertionError("Expected failure did not occur.")

    finally:
        if query.isActive:
            query.stop()


def read_output(
    spark: SparkSession,
    directory: Path,
) -> DataFrame:
    return spark.read.option("recursiveFileLookup", "true").parquet(str(directory))


def main() -> None:
    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
    topic = os.environ["SPARK_SMOKE_TOPIC"]

    if not topic.startswith("creator.smoke.recovery."):
        raise ValueError("Invalid recovery test topic.")

    spark = (
        SparkSession.builder.appName("spark-failure-recovery")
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
            output = root / "output"
            checkpoint = root / "checkpoint"

            publish(
                spark,
                bootstrap,
                topic,
                [
                    make_record("event-a", 0, "QUESTION"),
                    make_record("event-b", 10, "CONTENT_REQUEST"),
                    make_record("event-c", 20, "REACTION"),
                    make_record("event-a", 0, "QUESTION"),
                ],
            )

            records = (
                spark.readStream.format("kafka")
                .option("kafka.bootstrap.servers", bootstrap)
                .option("subscribe", topic)
                .option("startingOffsets", "earliest")
                .option("failOnDataLoss", "true")
                .load()
                .withColumn(
                    "topic",
                    F.lit(EVENT_TOPICS["chat.signal"]),
                )
            )

            events = select_valid_events(decode_kafka_dataframe(records))

            aggregates = aggregate_chat_windows(deduplicate_events(events))

            initial_batches: list[int] = []
            failed_batches: list[int] = []

            run_query(
                aggregates,
                make_sink(
                    output,
                    initial_batches,
                    failed_batches,
                    inject_failure=False,
                ),
                checkpoint,
            )

            print("Initial state checkpoint: PASS")

            publish(
                spark,
                bootstrap,
                topic,
                [
                    make_record(
                        "watermark-advance",
                        181,
                        "OTHER",
                    ),
                ],
            )

            interrupted_batches: list[int] = []

            run_query(
                aggregates,
                make_sink(
                    output,
                    interrupted_batches,
                    failed_batches,
                    inject_failure=True,
                ),
                checkpoint,
                expect_failure=True,
            )

            assert len(failed_batches) == 1

            failed_batch_id = failed_batches[0]

            failed_output = output / f"batch-{failed_batch_id:08d}"

            assert failed_output.is_dir()

            commit_path = checkpoint / "commits" / str(failed_batch_id)

            assert not commit_path.exists()

            assert (checkpoint / "offsets" / str(failed_batch_id)).exists()

            before_recovery = read_output(
                spark,
                output,
            ).collect()

            assert len(before_recovery) == 1
            assert before_recovery[0].message_count == 3

            print("Output written before failure: PASS")
            print("Uncommitted checkpoint detected: PASS")
            print("Failed batch ID:", failed_batch_id)

            replayed_batches: list[int] = []

            run_query(
                aggregates,
                make_sink(
                    output,
                    replayed_batches,
                    failed_batches,
                    inject_failure=False,
                ),
                checkpoint,
            )

            assert failed_batch_id in replayed_batches
            assert commit_path.exists()

            after_recovery = read_output(
                spark,
                output,
            ).collect()

            assert len(after_recovery) == 1

            result = after_recovery[0]

            assert result.message_count == 3
            assert result.question_count == 1
            assert result.content_request_count == 1
            assert result.reaction_count == 1

            print("Failed microbatch replay: PASS")
            print("Checkpoint commit after recovery: PASS")
            print("Stateful aggregation recovery: PASS")
            print("Idempotent sink replay: PASS")
            print("Final aggregate rows:", len(after_recovery))
            print("Final message count:", result.message_count)
            print("Failure recovery: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
