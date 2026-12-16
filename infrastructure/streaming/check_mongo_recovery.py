import os
import re
from pathlib import Path
from tempfile import TemporaryDirectory

from pyspark.sql import DataFrame

from infrastructure.streaming.benchmark_pipeline import (
    encode,
    make_event,
    publish,
    read_test_source,
)
from infrastructure.streaming.check_failure_recovery import (
    FAILURE_MARKER,
    run_query,
)
from src.common.topics import EVENT_TOPICS
from src.serving.mongo_sink import MongoServingSink
from src.serving.runtime import (
    create_writer_client,
    verify_serving_collections,
)
from src.serving.schema import CHAT_COLLECTION, DATABASE_NAME
from src.streaming.chat_aggregates import aggregate_chat_windows
from src.streaming.event_time import (
    deduplicate_events,
    select_valid_events,
)
from src.streaming.main import create_spark_session
from src.streaming.mongo_adapter import create_batch_sink
from src.streaming.pipeline import BatchSink
from src.streaming.source import decode_kafka_dataframe


def main() -> None:
    topic = os.environ["SPARK_SMOKE_TOPIC"]

    match = re.fullmatch(
        r"creator\.smoke\.mongo\.recovery\.([a-f0-9]{32})",
        topic,
    )

    if match is None:
        raise ValueError("Invalid recovery test topic.")

    run_id = match.group(1)

    bootstrap = os.environ["KAFKA_BOOTSTRAP_SERVERS"]

    channel_id = f"mongo-recovery-{run_id}"

    document_filter = {
        "source": "synthetic",
        "channel_id": channel_id,
    }

    spark = create_spark_session()

    spark.sparkContext.setLogLevel("ERROR")

    def record(
        event_id: str,
        seconds: int,
        intent: str,
    ) -> tuple[str, str]:
        return encode(
            make_event(
                "chat.signal",
                f"{run_id}-{event_id}",
                seconds,
                {
                    "intent": intent,
                    "topic": None,
                    "confidence": 0.9,
                    "model_version": "recovery-model-v1",
                },
                channel_id=channel_id,
            ),
        )

    try:
        with create_writer_client() as client:
            database = client[DATABASE_NAME]

            verify_serving_collections(database)

            collection = database[CHAT_COLLECTION]

            mongo_sink = MongoServingSink(database)

            actual_sink = create_batch_sink(
                mongo_sink,
                CHAT_COLLECTION,
            )

            failed_batches: list[int] = []

            def instrumented_sink(
                processed_batches: list[int],
                *,
                inject_failure: bool,
            ) -> BatchSink:
                def write_batch(
                    batch: DataFrame,
                    batch_id: int,
                ) -> None:
                    actual_sink(batch, batch_id)

                    processed_batches.append(batch_id)

                    if (
                        inject_failure
                        and collection.count_documents(
                            document_filter,
                        )
                        > 0
                    ):
                        failed_batches.append(batch_id)

                        raise RuntimeError(FAILURE_MARKER)

                return write_batch

            try:
                with TemporaryDirectory(
                    dir="/app/checkpoints",
                ) as directory:
                    checkpoint = Path(directory) / "checkpoint"

                    publish(
                        spark,
                        bootstrap,
                        topic,
                        [
                            record("event-a", 0, "QUESTION"),
                            record("event-b", 10, "CONTENT_REQUEST"),
                            record("event-c", 20, "REACTION"),
                            record("event-a", 0, "QUESTION"),
                        ],
                    )

                    records = read_test_source(
                        spark,
                        bootstrap,
                        {
                            topic: EVENT_TOPICS["chat.signal"],
                        },
                    )

                    events = select_valid_events(
                        decode_kafka_dataframe(records),
                    )

                    aggregates = aggregate_chat_windows(
                        deduplicate_events(events),
                    )

                    initial_batches: list[int] = []

                    run_query(
                        aggregates,
                        instrumented_sink(
                            initial_batches,
                            inject_failure=False,
                        ),
                        checkpoint,
                    )

                    assert (
                        collection.count_documents(
                            document_filter,
                        )
                        == 0
                    )

                    print("Initial state checkpoint: PASS")

                    publish(
                        spark,
                        bootstrap,
                        topic,
                        [
                            record(
                                "watermark-advance",
                                181,
                                "OTHER",
                            ),
                        ],
                    )

                    interrupted_batches: list[int] = []

                    run_query(
                        aggregates,
                        instrumented_sink(
                            interrupted_batches,
                            inject_failure=True,
                        ),
                        checkpoint,
                        expect_failure=True,
                    )

                    assert len(failed_batches) == 1

                    failed_batch_id = failed_batches[0]

                    commit_path = checkpoint / "commits" / str(failed_batch_id)

                    offset_path = checkpoint / "offsets" / str(failed_batch_id)

                    assert not commit_path.exists()
                    assert offset_path.exists()

                    before_recovery = collection.find_one(
                        document_filter,
                    )

                    assert before_recovery is not None

                    assert (
                        collection.count_documents(
                            document_filter,
                        )
                        == 1
                    )

                    assert before_recovery["message_count"] == 3

                    print("MongoDB write before failure: PASS")
                    print("Uncommitted checkpoint detected: PASS")
                    print("Failed batch ID:", failed_batch_id)

                    replayed_batches: list[int] = []

                    run_query(
                        aggregates,
                        instrumented_sink(
                            replayed_batches,
                            inject_failure=False,
                        ),
                        checkpoint,
                    )

                    assert failed_batch_id in replayed_batches

                    assert commit_path.exists()

                    assert (
                        collection.count_documents(
                            document_filter,
                        )
                        == 1
                    )

                    after_recovery = collection.find_one(
                        document_filter,
                    )

                    assert after_recovery is not None

                    assert after_recovery == before_recovery

                    assert after_recovery["message_count"] == 3
                    assert after_recovery["question_count"] == 1
                    assert after_recovery["content_request_count"] == 1
                    assert after_recovery["reaction_count"] == 1

                    print("Failed microbatch replay: PASS")
                    print("Checkpoint commit after recovery: PASS")
                    print("Stateful aggregation recovery: PASS")
                    print("MongoDB document identity preservation: PASS")
                    print("MongoDB idempotent replay: PASS")
                    print("Final aggregate documents: 1")
                    print("Final message count: 3")

            finally:
                collection.delete_many(document_filter)

                assert (
                    collection.count_documents(
                        document_filter,
                    )
                    == 0
                )

                print("Recovery test data cleanup: PASS")

        print("MongoDB failure recovery: PASS")

    finally:
        spark.stop()


if __name__ == "__main__":
    main()
