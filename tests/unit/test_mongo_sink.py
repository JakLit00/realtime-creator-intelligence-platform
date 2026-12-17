from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest
from pymongo import ReplaceOne, UpdateOne

from src.serving.mongo_sink import (
    MongoServingSink,
    ServingValidationError,
    build_operation,
    prepare_document,
)
from src.serving.schema import (
    AUDIENCE_COLLECTION,
    CHAT_COLLECTION,
    HEALTH_COLLECTION,
    INTENT_COUNT_FIELDS,
    TECHNICAL_COUNT_FIELDS,
)

START = datetime(2026, 12, 16, 12, 0)
END = START + timedelta(minutes=1)


def chat_row():
    return {
        "source": "synthetic",
        "channel_id": "test-channel",
        "window_start": START,
        "window_end": END,
        "message_count": 10,
        "classified_count": 8,
        "classification_coverage": 0.8,
        **dict.fromkeys(INTENT_COUNT_FIELDS, 0),
        **dict.fromkeys(TECHNICAL_COUNT_FIELDS, 0),
        "question_count": 8,
        "unclassified_count": 2,
    }


def audience_row():
    return {
        "source": "synthetic",
        "channel_id": "test-channel",
        "stream_id": "test-stream",
        "window_start": START,
        "window_end": END,
        "snapshot_count": 2,
        "viewer_sample_count": 2,
        "viewer_avg": 150.0,
        "viewer_min": 100,
        "viewer_max": 200,
        "viewer_latest": 200,
        "first_observed_at": START,
        "last_observed_at": START + timedelta(seconds=30),
        "category_id": "test-category",
        "status": "ONLINE",
        "stream_started_at": START - timedelta(hours=1),
    }


def health_row(closed=False):
    return {
        "source": "synthetic",
        "event_id": "close-event" if closed else "open-event",
        "event_time": END if closed else START,
        "ingested_at": END,
        "channel_id": None,
        "stream_id": None,
        "gap_id": "test-gap",
        "source_session_id": "test-session",
        "transport": "SYNTHETIC",
        "status": "GAP_CLOSED" if closed else "GAP_OPEN",
        "reason": "CONNECTION_LOST",
        "gap_start": START,
        "gap_end": END if closed else None,
        "gap_duration_us": 60_000_000 if closed else None,
    }


def test_prepare_chat_document():
    document = prepare_document(
        CHAT_COLLECTION,
        chat_row(),
    )

    assert document["schema_version"] == 1
    assert document["window_start"].tzinfo == UTC
    assert document["message_count"] == 10


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("message_count", 0),
        ("message_count", True),
        ("question_count", 7),
        ("classified_count", 9),
        ("technical_audio_count", 1),
        ("classification_coverage", 0.9),
        ("classification_coverage", float("nan")),
        ("window_end", END + timedelta(minutes=1)),
    ],
)
def test_invalid_chat_document(field, value):
    row = chat_row()
    row[field] = value

    with pytest.raises(ServingValidationError):
        prepare_document(CHAT_COLLECTION, row)


def test_reject_unexpected_fields():
    row = chat_row()
    row["raw_message"] = "unexpected content"

    with pytest.raises(ServingValidationError):
        prepare_document(CHAT_COLLECTION, row)


def test_online_audience_document():
    document = prepare_document(
        AUDIENCE_COLLECTION,
        audience_row(),
    )

    assert document["viewer_avg"] == 150.0
    assert document["viewer_latest"] == 200
    assert document["status"] == "ONLINE"


def test_offline_audience_document():
    row = audience_row()

    row.update(
        {
            "status": "OFFLINE",
            "stream_id": None,
            "category_id": None,
            "viewer_sample_count": 0,
            "viewer_avg": None,
            "viewer_min": None,
            "viewer_max": None,
            "viewer_latest": None,
            "stream_started_at": None,
        },
    )

    document = prepare_document(
        AUDIENCE_COLLECTION,
        row,
    )

    assert document["viewer_sample_count"] == 0
    assert document["viewer_avg"] is None


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("viewer_avg", 300.0),
        ("viewer_latest", 300),
        ("viewer_min", -1),
        ("viewer_sample_count", 3),
        ("last_observed_at", END),
        ("status", "OFFLINE"),
    ],
)
def test_invalid_audience_document(field, value):
    row = audience_row()
    row[field] = value

    with pytest.raises(ServingValidationError):
        prepare_document(AUDIENCE_COLLECTION, row)


@pytest.mark.parametrize("closed", [False, True])
def test_health_document(closed):
    document = prepare_document(
        HEALTH_COLLECTION,
        health_row(closed),
    )

    assert document["gap_id"] == "test-gap"

    if closed:
        assert document["gap_duration_us"] == 60_000_000
    else:
        assert document["gap_duration_us"] is None


def test_invalid_health_duration():
    row = health_row(closed=True)
    row["gap_duration_us"] = 1

    with pytest.raises(ServingValidationError):
        prepare_document(HEALTH_COLLECTION, row)


def test_window_operation_type():
    assert isinstance(
        build_operation(
            CHAT_COLLECTION,
            chat_row(),
        ),
        ReplaceOne,
    )


@pytest.mark.parametrize("closed", [False, True])
def test_health_operation_type(closed):
    assert isinstance(
        build_operation(
            HEALTH_COLLECTION,
            health_row(closed),
        ),
        UpdateOne,
    )


def test_sink_batching():
    database = MagicMock()

    collection = database.__getitem__.return_value

    batch_lengths = []

    def record_batch(operations, *, ordered):
        assert ordered is True

        batch_lengths.append(len(operations))

        return MagicMock(acknowledged=True)

    collection.bulk_write.side_effect = record_batch

    sink = MongoServingSink(
        database,
        batch_size=2,
    )

    processed = sink.write(
        CHAT_COLLECTION,
        [chat_row() for _ in range(5)],
    )

    assert processed == 5
    assert batch_lengths == [2, 2, 1]


def test_empty_batch():
    database = MagicMock()

    sink = MongoServingSink(database)

    assert sink.write(CHAT_COLLECTION, []) == 0

    database.__getitem__.return_value.bulk_write.assert_not_called()


def test_write_failure_is_propagated():
    database = MagicMock()

    collection = database.__getitem__.return_value

    collection.bulk_write.side_effect = RuntimeError(
        "Simulated write failure.",
    )

    sink = MongoServingSink(database)

    with pytest.raises(RuntimeError, match="Simulated write failure"):
        sink.write(CHAT_COLLECTION, [chat_row()])


def test_unacknowledged_write():
    database = MagicMock()

    collection = database.__getitem__.return_value

    collection.bulk_write.return_value = MagicMock(
        acknowledged=False,
    )

    sink = MongoServingSink(database)

    with pytest.raises(RuntimeError, match="Unacknowledged"):
        sink.write(CHAT_COLLECTION, [chat_row()])


@pytest.mark.parametrize(
    ("farewell", "evaluated"),
    [
        (0, 0),
        (2, 8),
        (10, 10),
    ],
)
def test_valid_farewell_counts(farewell, evaluated):
    row = chat_row()

    row.update(
        {
            "farewell_count": farewell,
            "farewell_evaluated_count": evaluated,
        }
    )

    document = prepare_document(CHAT_COLLECTION, row)

    assert document["farewell_count"] == farewell
    assert document["farewell_evaluated_count"] == evaluated


@pytest.mark.parametrize(
    "extra_fields",
    [
        {"farewell_count": 1},
        {"farewell_evaluated_count": 1},
        {"farewell_count": -1, "farewell_evaluated_count": 5},
        {"farewell_count": True, "farewell_evaluated_count": 5},
        {"farewell_count": 1, "farewell_evaluated_count": 11},
        {"farewell_count": 6, "farewell_evaluated_count": 5},
        {"farewell_count": 1.5, "farewell_evaluated_count": 5},
        {"farewell_count": None, "farewell_evaluated_count": 5},
    ],
)
def test_invalid_farewell_counts(extra_fields):
    row = chat_row()
    row.update(extra_fields)

    with pytest.raises(ServingValidationError):
        prepare_document(CHAT_COLLECTION, row)


def test_legacy_chat_without_farewell_counts():
    document = prepare_document(
        CHAT_COLLECTION,
        chat_row(),
    )

    assert "farewell_count" not in document
    assert "farewell_evaluated_count" not in document
