from collections.abc import Iterable, Mapping
from datetime import UTC, datetime, timedelta
from math import isclose, isfinite
from typing import Any

from pymongo import ReplaceOne, UpdateOne
from pymongo.database import Database

from src.serving.schema import (
    AUDIENCE_COLLECTION,
    AUDIENCE_FIELDS,
    CHAT_COLLECTION,
    CHAT_FAREWELL_FIELDS,
    CHAT_FIELDS,
    HEALTH_COLLECTION,
    HEALTH_FIELDS,
    INTENT_COUNT_FIELDS,
    SCHEMA_VERSION,
    TECHNICAL_COUNT_FIELDS,
)

DEFAULT_BATCH_SIZE = 500

COLLECTION_FIELDS = {
    CHAT_COLLECTION: CHAT_FIELDS,
    AUDIENCE_COLLECTION: AUDIENCE_FIELDS,
    HEALTH_COLLECTION: HEALTH_FIELDS,
}

BUSINESS_KEYS = {
    CHAT_COLLECTION: (
        "source",
        "channel_id",
        "window_start",
    ),
    AUDIENCE_COLLECTION: (
        "source",
        "channel_id",
        "window_start",
        "stream_id",
    ),
    HEALTH_COLLECTION: (
        "source",
        "gap_id",
    ),
}


class ServingValidationError(ValueError):
    pass


def normalize_datetime(value: Any) -> datetime:
    if not isinstance(value, datetime):
        raise ServingValidationError("Invalid datetime value.")

    if value.tzinfo is None or value.utcoffset() is None:
        return value.replace(tzinfo=UTC)

    return value.astimezone(UTC)


def validate_integer(
    value: Any,
    *,
    minimum: int = 0,
) -> int:
    if type(value) is not int:
        raise ServingValidationError("Invalid integer type.")

    if not minimum <= value <= 2**63 - 1:
        raise ServingValidationError("Integer outside accepted range.")

    return value


def validate_window(document: dict[str, Any]) -> None:
    start = document["window_start"]
    end = document["window_end"]

    if end - start != timedelta(minutes=1):
        raise ServingValidationError("Invalid window duration.")

    if start.second != 0 or start.microsecond != 0:
        raise ServingValidationError("Misaligned window boundary.")


def validate_chat(document: dict[str, Any]) -> None:
    validate_window(document)

    messages = validate_integer(
        document["message_count"],
        minimum=1,
    )

    classified = validate_integer(document["classified_count"])

    if "farewell_count" in document:
        farewell = validate_integer(document["farewell_count"])

        evaluated = validate_integer(
            document["farewell_evaluated_count"],
        )

        if not farewell <= evaluated <= messages:
            raise ServingValidationError(
                "Farewell counts do not reconcile.",
            )

    for field in (
        *INTENT_COUNT_FIELDS,
        *TECHNICAL_COUNT_FIELDS,
    ):
        validate_integer(document[field])

    if sum(document[field] for field in INTENT_COUNT_FIELDS) != messages:
        raise ServingValidationError("Intent counts do not reconcile.")

    if classified != messages - document["unclassified_count"]:
        raise ServingValidationError("Classified count mismatch.")

    technical_total = sum(document[field] for field in TECHNICAL_COUNT_FIELDS)

    if technical_total != document["technical_issue_count"]:
        raise ServingValidationError("Technical counts do not reconcile.")

    coverage = document["classification_coverage"]

    if (
        type(coverage) is not float
        or not isfinite(coverage)
        or not 0 <= coverage <= 1
        or not isclose(
            coverage,
            classified / messages,
            rel_tol=1e-9,
            abs_tol=1e-12,
        )
    ):
        raise ServingValidationError("Invalid classification coverage.")


def validate_audience(document: dict[str, Any]) -> None:
    validate_window(document)

    snapshots = validate_integer(
        document["snapshot_count"],
        minimum=1,
    )

    samples = validate_integer(document["viewer_sample_count"])

    first = document["first_observed_at"]
    last = document["last_observed_at"]

    if not (document["window_start"] <= first <= last < document["window_end"]):
        raise ServingValidationError("Invalid observation boundaries.")

    viewer_fields = (
        "viewer_avg",
        "viewer_min",
        "viewer_max",
        "viewer_latest",
    )

    status = document["status"]

    if status == "OFFLINE":
        nullable_fields = (
            *viewer_fields,
            "stream_id",
            "category_id",
            "stream_started_at",
        )

        if samples != 0:
            raise ServingValidationError("Offline sample count mismatch.")

        if any(document[field] is not None for field in nullable_fields):
            raise ServingValidationError("Offline audience contains live data.")

        return

    if status != "ONLINE":
        raise ServingValidationError("Invalid stream status.")

    if samples != snapshots:
        raise ServingValidationError("Online sample count mismatch.")

    if not document["stream_id"] or document["stream_started_at"] is None:
        raise ServingValidationError("Missing online stream identity.")

    minimum = validate_integer(document["viewer_min"])
    maximum = validate_integer(document["viewer_max"])
    latest = validate_integer(document["viewer_latest"])

    average = document["viewer_avg"]

    if (
        type(average) is not float
        or not isfinite(average)
        or not minimum <= average <= maximum
        or not minimum <= latest <= maximum
    ):
        raise ServingValidationError("Invalid viewer statistics.")


def validate_health(document: dict[str, Any]) -> None:
    status = document["status"]
    start = document["gap_start"]
    end = document["gap_end"]
    duration = document["gap_duration_us"]

    if document["event_time"] < start:
        raise ServingValidationError("Invalid gap event time.")

    if status == "GAP_OPEN":
        if end is not None or duration is not None:
            raise ServingValidationError("Open gap contains closure data.")

        return

    if status != "GAP_CLOSED":
        raise ServingValidationError("Invalid gap status.")

    if end is None or end < start:
        raise ServingValidationError("Invalid gap boundaries.")

    duration = validate_integer(duration)

    expected_duration = (end - start) // timedelta(microseconds=1)

    if duration != expected_duration:
        raise ServingValidationError("Gap duration mismatch.")


def prepare_document(
    collection_name: str,
    row: Mapping[str, Any],
) -> dict[str, Any]:
    if collection_name not in COLLECTION_FIELDS:
        raise ServingValidationError("Unsupported serving collection.")

    fields = COLLECTION_FIELDS[collection_name]

    expected_fields = set(fields) - {"schema_version"}

    accepted_field_sets = [expected_fields]

    if collection_name == CHAT_COLLECTION:
        accepted_field_sets.append(
            expected_fields | set(CHAT_FAREWELL_FIELDS),
        )

    if set(row) not in accepted_field_sets:
        raise ServingValidationError("Unexpected serving document fields.")

    document = {
        **row,
        "schema_version": SCHEMA_VERSION,
    }

    for field, rule in fields.items():
        if "date" in rule["bsonType"]:
            value = document[field]

            if value is not None:
                document[field] = normalize_datetime(value)

    if collection_name == CHAT_COLLECTION:
        validate_chat(document)

    elif collection_name == AUDIENCE_COLLECTION:
        validate_audience(document)

    else:
        validate_health(document)

    return document


def build_operation(
    collection_name: str,
    row: Mapping[str, Any],
) -> ReplaceOne | UpdateOne:
    document = prepare_document(
        collection_name,
        row,
    )

    identity = {field: document[field] for field in BUSINESS_KEYS[collection_name]}

    if collection_name == HEALTH_COLLECTION:
        operator = "$setOnInsert" if document["status"] == "GAP_OPEN" else "$set"

        return UpdateOne(
            identity,
            {operator: document},
            upsert=True,
        )

    return ReplaceOne(
        identity,
        document,
        upsert=True,
    )


class MongoServingSink:
    def __init__(
        self,
        database: Database[dict[str, Any]],
        batch_size: int = DEFAULT_BATCH_SIZE,
    ) -> None:
        if batch_size <= 0:
            raise ValueError("Batch size must be positive.")

        self._database = database
        self._batch_size = batch_size

    def write(
        self,
        collection_name: str,
        rows: Iterable[Mapping[str, Any]],
    ) -> int:
        if collection_name not in COLLECTION_FIELDS:
            raise ServingValidationError("Unsupported serving collection.")

        collection = self._database[collection_name]

        operations: list[ReplaceOne | UpdateOne] = []

        processed = 0

        def flush() -> None:
            nonlocal processed

            if not operations:
                return

            result = collection.bulk_write(
                operations,
                ordered=True,
            )

            if not result.acknowledged:
                raise RuntimeError("Unacknowledged MongoDB write.")

            processed += len(operations)

            operations.clear()

        for row in rows:
            operations.append(
                build_operation(
                    collection_name,
                    row,
                ),
            )

            if len(operations) >= self._batch_size:
                flush()

        flush()

        return processed
