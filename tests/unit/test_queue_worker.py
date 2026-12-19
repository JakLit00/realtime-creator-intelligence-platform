from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock, patch
from urllib.error import URLError

import pytest

from src.insights.llm import InsightGenerationError
from src.insights.queue_worker import (
    MAX_ATTEMPTS,
    InsightQueueWorker,
    build_failure_update,
)

NOW = datetime(2026, 12, 16, 12, 30, tzinfo=UTC)


@pytest.fixture
def worker_context():
    database = MagicMock()
    collection = MagicMock()

    database.__getitem__.return_value = collection

    collection.find_one.return_value = {
        "group_id": "test-group",
        "status": "PENDING",
        "attempt_count": 0,
        "anomaly_ids": ["anomaly-a"],
    }

    collection.update_one.return_value.acknowledged = True
    collection.update_one.return_value.matched_count = 1

    return InsightQueueWorker(database), collection


@pytest.mark.parametrize(
    ("attempt", "delay"),
    [
        (1, 30),
        (2, 120),
        (3, 300),
    ],
)
def test_retry_schedule(attempt: int, delay: int):
    result = build_failure_update(
        attempt,
        "URLError",
        NOW,
    )

    assert result["status"] == "PENDING"
    assert result["attempt_count"] == attempt
    assert result["last_error"] == "URLError"

    assert result["next_attempt_at"] == (NOW + timedelta(seconds=delay))


def test_retry_exhaustion():
    result = build_failure_update(
        MAX_ATTEMPTS,
        "InsightGenerationError",
        NOW,
    )

    assert result["status"] == "FAILED"
    assert result["next_attempt_at"] is None
    assert result["attempt_count"] == MAX_ATTEMPTS
    permanent = build_failure_update(1, "INVALID_EVIDENCE", NOW, retryable=False)
    assert permanent["status"] == "FAILED"
    assert permanent["next_attempt_at"] is None


def test_invalid_attempt_count():
    with pytest.raises(ValueError):
        build_failure_update(
            0,
            "URLError",
            NOW,
        )


def test_empty_queue(worker_context):
    worker, collection = worker_context

    collection.find_one.return_value = None

    assert worker.process_next("twitch") is None

    collection.update_one.assert_not_called()


def test_successful_generation(worker_context):
    worker, collection = worker_context

    with (
        patch.object(
            worker,
            "_still_valid",
            return_value=True,
        ),
        patch(
            "src.insights.queue_worker.InsightService.generate_or_load",
            return_value={
                "anomaly_ids": ["anomaly-a"],
                "insight_id": "insight-a",
            },
        ) as generator,
    ):
        result = worker.process_next("twitch")

    generator.assert_called_once_with("test-group")

    assert result == "COMPLETED"

    fields = collection.update_one.call_args.args[1]["$set"]

    assert fields["status"] == "COMPLETED"
    assert fields["insight_id"] == "insight-a"
    assert fields["attempt_count"] == 1
    assert fields["next_attempt_at"] is None


def test_suppression_before_inference(worker_context):
    worker, collection = worker_context

    with (
        patch.object(
            worker,
            "_still_valid",
            return_value=False,
        ),
        patch(
            "src.insights.queue_worker.InsightService.generate_or_load",
        ) as generator,
    ):
        result = worker.process_next("twitch")

    generator.assert_not_called()

    assert result == "SUPPRESSED"

    fields = collection.update_one.call_args.args[1]["$set"]

    assert fields["attempt_count"] == 0
    assert fields["last_error"] == "SOURCE_DATA_CHANGED"


def test_suppression_after_inference(worker_context):
    worker, collection = worker_context

    with (
        patch.object(
            worker,
            "_still_valid",
            side_effect=[True, False],
        ),
        patch(
            "src.insights.queue_worker.InsightService.generate_or_load",
            return_value={
                "anomaly_ids": ["anomaly-a"],
                "insight_id": "insight-a",
            },
        ),
    ):
        result = worker.process_next("twitch")

    assert result == "SUPPRESSED"

    fields = collection.update_one.call_args.args[1]["$set"]

    assert fields["attempt_count"] == 1


@pytest.mark.parametrize(
    "error",
    [
        URLError("Ollama unavailable"),
        InsightGenerationError("Unavailable", code="OLLAMA_UNAVAILABLE", retryable=True),
        TimeoutError("Inference timeout"),
    ],
)
def test_generation_failure_schedules_retry(
    worker_context,
    error,
):
    worker, collection = worker_context

    with (
        patch.object(
            worker,
            "_still_valid",
            return_value=True,
        ),
        patch(
            "src.insights.queue_worker.InsightService.generate_or_load",
            side_effect=error,
        ),
    ):
        result = worker.process_next("twitch")

    assert result == "PENDING"

    fields = collection.update_one.call_args.args[1]["$set"]

    assert fields["attempt_count"] == 1
    assert fields["last_error"] == (
        error.code if isinstance(error, InsightGenerationError) else type(error).__name__
    )
    assert fields["next_attempt_at"] is not None


def test_failed_job_after_final_attempt(worker_context):
    worker, collection = worker_context

    collection.find_one.return_value["attempt_count"] = MAX_ATTEMPTS - 1

    with (
        patch.object(
            worker,
            "_still_valid",
            return_value=True,
        ),
        patch(
            "src.insights.queue_worker.InsightService.generate_or_load",
            side_effect=URLError("Ollama unavailable"),
        ),
    ):
        result = worker.process_next("twitch")

    assert result == "FAILED"

    fields = collection.update_one.call_args.args[1]["$set"]

    assert fields["attempt_count"] == MAX_ATTEMPTS
    assert fields["next_attempt_at"] is None


def test_invalid_state_transition(worker_context):
    worker, collection = worker_context

    collection.update_one.return_value.matched_count = 0

    with (
        patch.object(
            worker,
            "_still_valid",
            return_value=False,
        ),
        pytest.raises(
            RuntimeError,
            match="Work item state update failed",
        ),
    ):
        worker.process_next("twitch")
