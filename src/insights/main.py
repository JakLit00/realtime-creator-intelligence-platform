import argparse
import logging
import signal
from collections import Counter
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from pathlib import Path
from threading import Event
from typing import Any

from pymongo import MongoClient
from pymongo.database import Database
from pymongo.errors import PyMongoError

from src.common.metrics_http import serve_metrics
from src.insights.features import WindowKind
from src.insights.llm import DEFAULT_MODEL, PROMPT_VERSION
from src.insights.metrics import AI_REGISTRY
from src.insights.monitoring import run_monitoring_loop
from src.insights.queue_worker import InsightQueueWorker
from src.insights.runtime_metrics import (
    DATABASE_FAILURES,
    DETECTION_DURATION,
    DETECTION_WINDOWS,
    GENERATION_OUTCOMES,
    WORKER_RUNNING,
)
from src.insights.schema import (
    INSIGHTS_INDEXES,
    INSIGHTS_VALIDATORS,
)
from src.insights.work_items import WorkItemStore
from src.serving.runtime import verify_serving_collections
from src.serving.schema import DATABASE_NAME

PROJECT_ROOT = Path(__file__).resolve().parents[2]

WRITER_SECRET = PROJECT_ROOT / "secrets" / "mongo_writer.txt"

DETECTION_BATCH_SIZE = 100
DETECTION_POLL_SECONDS = 10
DETECTION_BACKLOG_POLL_SECONDS = 1

GENERATION_POLL_SECONDS = 2
GENERATION_FAILURE_POLL_SECONDS = 5

DATABASE_RETRY_SECONDS = 5

WINDOW_KINDS: tuple[WindowKind, ...] = (
    "chat",
    "audience",
)

LOGGER = logging.getLogger("creator.insights")


def create_local_writer_client() -> MongoClient[dict[str, Any]]:
    password = WRITER_SECRET.read_text(
        encoding="utf-8-sig",
    ).strip()

    if not password:
        raise RuntimeError("Missing MongoDB writer credentials.")

    return MongoClient(
        host="127.0.0.1",
        port=27017,
        username="pipeline_writer",
        password=password,
        authSource=DATABASE_NAME,
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        timeoutMS=30000,
        retryWrites=False,
        maxPoolSize=8,
        tz_aware=True,
    )


def verify_insights_collections(
    database: Database[dict[str, Any]],
) -> None:
    collections = set(
        database.list_collection_names(),
    )

    for name, validator in INSIGHTS_VALIDATORS.items():
        if name not in collections:
            raise RuntimeError(f"Missing insights collection: {name}")

        collection = database[name]
        options = collection.options()

        if (
            options.get("validator") != validator
            or options.get("validationLevel", "strict") != "strict"
            or options.get("validationAction", "error") != "error"
        ):
            raise RuntimeError(f"Invalid insights schema: {name}")

        indexes = collection.index_information()

        for index_name, keys, unique in INSIGHTS_INDEXES[name]:
            index = indexes.get(index_name)

            if index is None or index["key"] != keys or index.get("unique", False) != unique:
                raise RuntimeError(f"Invalid insights index: {index_name}")

        print(f"PASS: Insights collection - {name}")


def detect_batch(
    store: WorkItemStore,
    source: str,
    stop: Event,
    *,
    limit: int = DETECTION_BATCH_SIZE,
) -> Counter[str]:
    results: Counter[str] = Counter()

    for kind in WINDOW_KINDS:
        if stop.is_set():
            break

        windows = store.find_unprocessed(
            kind,
            source,
            limit=limit,
        )

        for window in windows:
            if stop.is_set():
                return results

            result = store.process_window(
                kind,
                window,
            )

            status = result["status"]

            results[status] += 1

            DETECTION_WINDOWS.labels(
                status=status,
            ).inc()

    return results


def run_detection_loop(
    database: Database[dict[str, Any]],
    source: str,
    stop: Event,
) -> None:
    store = WorkItemStore(database)

    LOGGER.info("Detection worker started.")

    WORKER_RUNNING.labels(
        worker="detection",
    ).set(1)

    try:
        while not stop.is_set():
            try:
                with DETECTION_DURATION.time():
                    results = detect_batch(
                        store,
                        source,
                        stop,
                    )

                if results:
                    LOGGER.info(
                        "Detection batch: %s",
                        dict(results),
                    )

                delay = DETECTION_BACKLOG_POLL_SECONDS if results else DETECTION_POLL_SECONDS

            except PyMongoError as error:
                DATABASE_FAILURES.labels(
                    worker="detection",
                ).inc()

                LOGGER.warning(
                    "Detection database failure: %s",
                    type(error).__name__,
                )

                delay = DATABASE_RETRY_SECONDS

            stop.wait(delay)

    finally:
        WORKER_RUNNING.labels(
            worker="detection",
        ).set(0)

        LOGGER.info("Detection worker stopped.")


def run_generation_loop(
    database: Database[dict[str, Any]],
    source: str,
    stop: Event,
) -> None:
    worker = InsightQueueWorker(database)

    LOGGER.info("Generation worker started.")

    WORKER_RUNNING.labels(
        worker="generation",
    ).set(1)

    try:
        while not stop.is_set():
            try:
                status = worker.process_next(source)

                if status is not None:
                    GENERATION_OUTCOMES.labels(
                        status=status,
                    ).inc()

                    LOGGER.info(
                        "Insight work item: %s",
                        status,
                    )

                if status is None:
                    delay = GENERATION_POLL_SECONDS

                elif status in {"PENDING", "FAILED"}:
                    delay = GENERATION_FAILURE_POLL_SECONDS

                else:
                    delay = 0

            except PyMongoError as error:
                DATABASE_FAILURES.labels(
                    worker="generation",
                ).inc()

                LOGGER.warning(
                    "Generation database failure: %s",
                    type(error).__name__,
                )

                delay = DATABASE_RETRY_SECONDS

            stop.wait(delay)

    finally:
        WORKER_RUNNING.labels(
            worker="generation",
        ).set(0)

        LOGGER.info("Generation worker stopped.")


def run_workers(
    database: Database[dict[str, Any]],
    source: str,
    stop: Event,
    *,
    stop_file: Path | None = None,
) -> None:
    with ThreadPoolExecutor(
        max_workers=3,
        thread_name_prefix="insights",
    ) as executor:
        futures = [
            executor.submit(
                run_detection_loop,
                database,
                source,
                stop,
            ),
            executor.submit(
                run_generation_loop,
                database,
                source,
                stop,
            ),
            executor.submit(
                run_monitoring_loop,
                database,
                source,
                stop,
            ),
        ]

        try:
            while not stop.is_set():
                if stop_file is not None and stop_file.exists():
                    LOGGER.info("Shutdown requested via stop file.")
                    stop.set()
                    break

                completed, _ = wait(
                    futures,
                    timeout=1,
                    return_when=FIRST_COMPLETED,
                )

                for future in completed:
                    future.result()

                if completed and not stop.is_set():
                    raise RuntimeError("Unexpected worker termination.")

        finally:
            stop.set()

        for future in futures:
            future.result()


def main() -> int:
    parser = argparse.ArgumentParser(
        description="Creator intelligence AI worker.",
    )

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

    parser.add_argument(
        "--source",
        choices=["twitch", "synthetic"],
        default="twitch",
    )

    parser.add_argument(
        "--stop-file",
        type=Path,
        default=None,
        help="Gracefully stop workers when the specified file appears.",
    )

    args = parser.parse_args()

    if args.stop_file is not None:
        if not args.run:
            parser.error("--stop-file requires --run.")

        if args.stop_file.exists():
            parser.error("Stop file already exists.")

    logging.basicConfig(
        level=logging.INFO,
        format=("%(asctime)s | %(levelname)s | %(threadName)s | %(message)s"),
    )

    stop = Event()

    def request_shutdown(
        signum: int,
        frame: Any,
    ) -> None:
        stop.set()

    signal.signal(
        signal.SIGINT,
        request_shutdown,
    )

    signal.signal(
        signal.SIGTERM,
        request_shutdown,
    )

    try:
        with create_local_writer_client() as client:
            client.admin.command("ping")

            database = client[DATABASE_NAME]

            print("MongoDB connection: PASS")

            verify_serving_collections(database)
            verify_insights_collections(database)

            print(f"Source: {args.source}")
            print(f"Model: {DEFAULT_MODEL}")
            print(f"Prompt: {PROMPT_VERSION}")
            print("Detection workers: 1")
            print("Generation workers: 1")
            print("Monitoring workers: 1")
            print("AI worker database readiness: PASS")

            if args.check:
                return 0

            with serve_metrics(
                AI_REGISTRY,
                port=8001,
                address="127.0.0.1",
            ) as port:
                print(f"AI metrics endpoint port: {port}")

                LOGGER.info("AI worker started.")

                run_workers(
                    database,
                    args.source,
                    stop,
                    stop_file=args.stop_file,
                )

            LOGGER.info("AI worker shutdown completed.")

        return 0

    except Exception as error:
        LOGGER.error(
            "AI worker failure: %s",
            type(error).__name__,
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
