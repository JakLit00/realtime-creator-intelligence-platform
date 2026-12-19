import json
import subprocess
from collections.abc import Callable
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path
from threading import Event
from time import perf_counter, sleep
from typing import Any
from unittest.mock import patch
from uuid import uuid4

from src.insights.llm import (
    DEFAULT_MODEL,
    PROMPT_VERSION,
    generate_insight,
)
from src.insights.main import (
    create_local_writer_client,
    run_workers,
)
from src.insights.schema import (
    ANOMALIES_COLLECTION,
    INSIGHTS_COLLECTION,
    WORK_ITEMS_COLLECTION,
)
from src.serving.mongo_sink import MongoServingSink
from src.serving.schema import (
    AUDIENCE_COLLECTION,
    CHAT_COLLECTION,
    DATABASE_NAME,
    HEALTH_COLLECTION,
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

ARTIFACT = PROJECT_ROOT / "artifacts" / "ml" / "ai_worker_benchmark.json"

CHANNEL_COUNT = 10
BASELINE_WINDOWS = 20

EXPECTED_WINDOWS = 420
EXPECTED_NORMAL = 400
EXPECTED_ANOMALIES = 40
EXPECTED_INSIGHTS = 20

NOW = datetime.now(UTC).replace(
    second=0,
    microsecond=0,
)

COLLECTIONS = (
    WORK_ITEMS_COLLECTION,
    INSIGHTS_COLLECTION,
    ANOMALIES_COLLECTION,
    CHAT_COLLECTION,
    AUDIENCE_COLLECTION,
)


def chat_row(
    channel_id: str,
    start: datetime,
    anomalous: bool,
) -> dict[str, Any]:
    return {
        "source": "synthetic",
        "channel_id": channel_id,
        "window_start": start,
        "window_end": start + timedelta(minutes=1),
        "message_count": 200 if anomalous else 100,
        "classified_count": 180 if anomalous else 90,
        "classification_coverage": 0.9,
        **dict.fromkeys(INTENT_COUNT_FIELDS, 0),
        **dict.fromkeys(TECHNICAL_COUNT_FIELDS, 0),
        "question_count": 100 if anomalous else 20,
        "positive_feedback_count": 60 if anomalous else 30,
        "reaction_count": 20 if anomalous else 40,
        "unclassified_count": 20 if anomalous else 10,
    }


def audience_row(
    channel_id: str,
    start: datetime,
    anomalous: bool,
) -> dict[str, Any]:
    viewers = 150 if anomalous else 100

    return {
        "source": "synthetic",
        "channel_id": channel_id,
        "stream_id": f"{channel_id}-stream",
        "window_start": start,
        "window_end": start + timedelta(minutes=1),
        "snapshot_count": 2,
        "viewer_sample_count": 2,
        "viewer_avg": float(viewers),
        "viewer_min": viewers,
        "viewer_max": viewers,
        "viewer_latest": viewers,
        "first_observed_at": start,
        "last_observed_at": start + timedelta(seconds=30),
        "category_id": "benchmark-category",
        "status": "ONLINE",
        "stream_started_at": NOW - timedelta(hours=1),
    }


def seed_channels(
    sink: MongoServingSink,
    channels: list[str],
) -> None:
    chat = []
    audience = []

    for channel in channels:
        for index in range(
            BASELINE_WINDOWS,
            -1,
            -1,
        ):
            start = NOW - timedelta(minutes=index)
            anomalous = index == 0

            chat.append(
                chat_row(
                    channel,
                    start,
                    anomalous,
                ),
            )

            audience.append(
                audience_row(
                    channel,
                    start,
                    anomalous,
                ),
            )

    sink.write(CHAT_COLLECTION, chat)
    sink.write(AUDIENCE_COLLECTION, audience)


def gpu_memory_mib() -> int | None:
    try:
        result = subprocess.run(
            [
                "nvidia-smi",
                "--query-gpu=memory.used",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=3,
            check=True,
        )

        return int(
            result.stdout.strip().splitlines()[0],
        )

    except (
        OSError,
        ValueError,
        IndexError,
        subprocess.SubprocessError,
    ):
        return None


def wait_until(
    condition: Callable[[], bool],
    future: Future,
    timeout: float,
    gpu_samples: list[int] | None = None,
) -> None:
    deadline = perf_counter() + timeout
    next_gpu_sample = 0.0

    while perf_counter() < deadline:
        if future.done():
            future.result()

            raise RuntimeError("AI worker stopped unexpectedly.")

        if condition():
            return

        if gpu_samples is not None and perf_counter() >= next_gpu_sample:
            memory = gpu_memory_mib()

            if memory is not None:
                gpu_samples.append(memory)

            next_gpu_sample = perf_counter() + 2

        sleep(0.25)

    raise TimeoutError("AI worker benchmark timed out.")


def main() -> None:
    run_id = f"ai-benchmark-{uuid4().hex}"

    channels = [f"{run_id}-{index}" for index in range(CHANNEL_COUNT)]

    scope = {
        "source": "synthetic",
        "channel_id": {
            "$in": channels,
        },
    }

    stop = Event()
    first_inference_started = Event()
    release_inference = Event()

    gpu_samples: list[int] = []

    generation_calls = 0

    def controlled_generation(
        model: str,
        anomalies: list[dict[str, Any]],
        *,
        context: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        nonlocal generation_calls

        generation_calls += 1

        if generation_calls == 1:
            first_inference_started.set()

            if not release_inference.wait(120):
                raise RuntimeError("Inference release timeout.")

        return generate_insight(
            model,
            anomalies,
            context=context,
        )

    with create_local_writer_client() as client:
        database = client[DATABASE_NAME]

        for name in (
            *COLLECTIONS,
            HEALTH_COLLECTION,
        ):
            if database[name].count_documents(
                {"source": "synthetic"},
            ):
                raise RuntimeError(f"Existing synthetic data in {name}.")

        sink = MongoServingSink(database)
        jobs = database[WORK_ITEMS_COLLECTION]
        insights = database[INSIGHTS_COLLECTION]
        anomalies = database[ANOMALIES_COLLECTION]

        overall_started = perf_counter()

        try:
            seed_started = perf_counter()

            seed_channels(
                sink,
                channels[:1],
            )

            seed_seconds = perf_counter() - seed_started

            with (
                patch(
                    "src.insights.insight_service.generate_insight",
                    side_effect=controlled_generation,
                ),
                ThreadPoolExecutor(
                    max_workers=1,
                ) as executor,
            ):
                future = executor.submit(
                    run_workers,
                    database,
                    "synthetic",
                    stop,
                )

                try:
                    wait_until(
                        first_inference_started.is_set,
                        future,
                        timeout=90,
                    )

                    print("\nPASS: First generation reached")

                    seed_started = perf_counter()

                    seed_channels(
                        sink,
                        channels[1:],
                    )

                    seed_seconds += perf_counter() - seed_started

                    detection_started = perf_counter()

                    wait_until(
                        lambda: jobs.count_documents(scope) == EXPECTED_WINDOWS,
                        future,
                        timeout=90,
                    )

                    detection_seconds = perf_counter() - detection_started

                    assert insights.count_documents(scope) == 0

                    assert (
                        jobs.count_documents(
                            {
                                **scope,
                                "status": "NO_ANOMALY",
                            }
                        )
                        == EXPECTED_NORMAL
                    )

                    assert (
                        jobs.count_documents(
                            {
                                **scope,
                                "status": "PENDING",
                            }
                        )
                        == EXPECTED_INSIGHTS
                    )

                    assert (
                        anomalies.count_documents(
                            scope,
                        )
                        == EXPECTED_ANOMALIES
                    )

                    print("PASS: Detection continued while generation was blocked")

                    print("PASS: All work items persisted")

                    print("PASS: Anomaly count reconciliation")

                    generation_started = perf_counter()

                    release_inference.set()

                    wait_until(
                        lambda: (
                            jobs.count_documents(
                                {
                                    **scope,
                                    "status": "COMPLETED",
                                }
                            )
                            == EXPECTED_INSIGHTS
                        ),
                        future,
                        timeout=300,
                        gpu_samples=gpu_samples,
                    )

                    generation_seconds = perf_counter() - generation_started

                    assert (
                        insights.count_documents(
                            scope,
                        )
                        == EXPECTED_INSIGHTS
                    )

                    assert generation_calls == EXPECTED_INSIGHTS

                    print("PASS: All pending insights generated")

                finally:
                    release_inference.set()
                    stop.set()

                future.result(timeout=150)

            assert (
                jobs.count_documents(
                    {
                        **scope,
                        "status": "PENDING",
                    }
                )
                == 0
            )

            assert (
                jobs.count_documents(
                    {
                        **scope,
                        "status": "FAILED",
                    }
                )
                == 0
            )

            print("PASS: Queue drained")
            print("PASS: Worker shutdown")

            results = {
                "model": DEFAULT_MODEL,
                "prompt_version": PROMPT_VERSION,
                "channels": CHANNEL_COUNT,
                "processed_windows": EXPECTED_WINDOWS,
                "normal_windows": EXPECTED_NORMAL,
                "detected_anomalies": EXPECTED_ANOMALIES,
                "generated_insights": EXPECTED_INSIGHTS,
                "generation_calls": generation_calls,
                "pending_jobs": 0,
                "failed_jobs": 0,
                "seed_seconds": round(
                    seed_seconds,
                    3,
                ),
                "detection_seconds_after_second_seed": round(
                    detection_seconds,
                    3,
                ),
                "generation_seconds": round(
                    generation_seconds,
                    3,
                ),
                "mean_generation_seconds_per_insight": round(
                    generation_seconds / EXPECTED_INSIGHTS,
                    3,
                ),
                "insights_per_minute": round(
                    EXPECTED_INSIGHTS / generation_seconds * 60,
                    2,
                ),
                "overall_seconds": round(
                    perf_counter() - overall_started,
                    3,
                ),
                "gpu_memory_sampled_peak_mib": (max(gpu_samples) if gpu_samples else None),
                "gpu_samples": len(gpu_samples),
            }

            ARTIFACT.parent.mkdir(
                parents=True,
                exist_ok=True,
            )

            ARTIFACT.write_text(
                json.dumps(
                    results,
                    indent=2,
                ),
                encoding="utf-8",
            )

            print("\nBENCHMARK RESULTS")
            print(json.dumps(results, indent=2))
            print(f"Results saved: {ARTIFACT}")

        finally:
            for name in COLLECTIONS:
                database[name].delete_many(scope)

                assert (
                    database[name].count_documents(
                        scope,
                    )
                    == 0
                )

            print("PASS: Benchmark data cleanup")

        print("AI worker benchmark: PASS")


if __name__ == "__main__":
    main()
