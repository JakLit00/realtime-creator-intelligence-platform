import argparse
import json
import logging
import os
import signal
from datetime import datetime, timedelta
from threading import Event
from types import FrameType

from pyspark.sql import SparkSession
from pyspark.sql.streaming import StreamingQuery

from src.common.metrics_http import serve_metrics
from src.serving.mongo_sink import MongoServingSink
from src.serving.runtime import (
    create_writer_client,
    verify_serving_collections,
)
from src.serving.schema import DATABASE_NAME
from src.streaming.metrics import (
    QUERY_NAMES,
    STREAMING_METRICS,
    STREAMING_REGISTRY,
)
from src.streaming.mongo_adapter import build_mongo_sinks
from src.streaming.pipeline import (
    StreamingConfig,
    build_streaming_frames,
    start_pipeline,
    stop_queries,
)

LOGGER = logging.getLogger(__name__)

QUERY_NAME_MAPPING = {f"creator-{name}-v1": name for name in QUERY_NAMES}


def create_spark_session() -> SparkSession:
    spark = (
        SparkSession.builder.appName(
            "creator-intelligence-streaming",
        )
        .config("spark.ui.enabled", "false")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "8")
        .config(
            "spark.sql.streaming.noDataMicroBatches.enabled",
            "true",
        )
        .getOrCreate()
    )

    spark.sparkContext.setLogLevel("WARN")

    return spark


def refresh_query_metrics(
    queries: list[StreamingQuery],
) -> None:
    for query in queries:
        name = QUERY_NAME_MAPPING.get(query.name)

        if name is None:
            raise ValueError("Unexpected streaming query name.")

        STREAMING_METRICS.set_active(
            name,
            query.isActive,
        )

        progress = query.lastProgress

        if progress is None:
            STREAMING_METRICS.observe(
                name,
                None,
            )
            continue

        STREAMING_METRICS.observe(
            name,
            json.loads(progress.json),
        )


def parse_arguments() -> argparse.Namespace:
    parser = argparse.ArgumentParser()

    mode = parser.add_mutually_exclusive_group(
        required=True,
    )

    mode.add_argument(
        "--check",
        action="store_true",
    )

    mode.add_argument(
        "--run",
        action="store_true",
    )

    mode.add_argument(
        "--drain",
        action="store_true",
        help="Process available Kafka records and terminate.",
    )

    return parser.parse_args()


def run_streaming(
    *,
    check_only: bool,
    drain_only: bool = False,
) -> None:
    shutdown_requested = Event()

    def request_shutdown(
        signum: int,
        frame: FrameType | None,
    ) -> None:
        shutdown_requested.set()

    signal.signal(signal.SIGTERM, request_shutdown)
    signal.signal(signal.SIGINT, request_shutdown)

    if datetime.now().astimezone().utcoffset() != timedelta(0):
        raise RuntimeError("Python runtime must use UTC.")

    config = StreamingConfig(
        bootstrap_servers=os.environ.get(
            "KAFKA_BOOTSTRAP_SERVERS",
            "kafka:9092",
        ),
    )

    queries: list[StreamingQuery] = []

    spark = create_spark_session()

    try:
        print("Spark version:", spark.version)
        print("Spark master:", spark.sparkContext.master)

        if spark.conf.get("spark.sql.session.timeZone") != "UTC":
            raise RuntimeError("Spark session must use UTC.")

        print("Spark runtime: PASS")

        with create_writer_client() as client:
            client.admin.command("ping")

            database = client[DATABASE_NAME]

            print("MongoDB writer connection: PASS")

            verify_serving_collections(database)

            print("MongoDB serving readiness: PASS")

            frames = build_streaming_frames(
                spark,
                config,
            )

            if not all(
                frame.isStreaming
                for frame in (
                    frames.chat,
                    frames.audience,
                    frames.source_health,
                    frames.dlq,
                )
            ):
                raise RuntimeError("Invalid streaming query plans.")

            print("Kafka streaming query plans: PASS")

            sink = MongoServingSink(database)

            sinks = build_mongo_sinks(sink)

            if check_only:
                print("Streaming startup check: PASS")
                return

            with serve_metrics(STREAMING_REGISTRY) as port:
                print(f"Streaming metrics endpoint port: {port}")

                try:
                    queries = start_pipeline(
                        frames,
                        sinks,
                        config,
                        available_now=drain_only,
                    )

                    print("Active streaming queries:", len(queries))

                    if drain_only:
                        print("Streaming pipeline: DRAINING")

                        for query in queries:
                            while not shutdown_requested.is_set():
                                if query.awaitTermination(1):
                                    break

                            if shutdown_requested.is_set():
                                raise RuntimeError(
                                    "Streaming drain interrupted.",
                                )

                        print("Streaming backlog drain: PASS")

                    else:
                        print("Streaming pipeline: RUNNING")

                        while not shutdown_requested.is_set():
                            refresh_query_metrics(queries)

                            terminated = spark.streams.awaitAnyTermination(1)
                            if terminated and not shutdown_requested.is_set():
                                raise RuntimeError(
                                    "Unexpected streaming query termination.",
                                )

                finally:
                    stop_queries(queries)

                    for name in QUERY_NAMES:
                        STREAMING_METRICS.set_active(name, False)

                    print("Streaming queries stopped.")

    finally:
        spark.stop()


def main() -> int:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )

    arguments = parse_arguments()

    try:
        run_streaming(
            check_only=arguments.check,
            drain_only=arguments.drain,
        )

    except Exception as error:
        LOGGER.error(
            "Streaming runtime failed: %s",
            type(error).__name__,
        )

        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
