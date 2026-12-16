import json
from dataclasses import dataclass
from typing import Any

from src.common.topics import INPUT_TOPIC_TYPES, event_partition_key
from src.common.validation import EventValidationError, validate_event

MAX_RECORD_BYTES = 64 * 1024
MAX_VIEWER_COUNT = 2**63 - 1


@dataclass(frozen=True)
class DecodedRecord:
    event: dict[str, Any] | None
    error_code: str | None

    @property
    def valid(self) -> bool:
        return self.event is not None and self.error_code is None


def _unique_object(
    pairs: list[tuple[str, Any]],
) -> dict[str, Any]:
    result: dict[str, Any] = {}

    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate JSON key.")

        result[key] = value

    return result


def _reject_constant(_value: str) -> None:
    raise ValueError("Invalid JSON numeric constant.")


def _invalid(error_code: str) -> DecodedRecord:
    return DecodedRecord(
        event=None,
        error_code=error_code,
    )


def decode_record(
    topic: str,
    key: bytes | bytearray | None,
    value: bytes | bytearray | None,
) -> DecodedRecord:
    expected_event_type = INPUT_TOPIC_TYPES.get(topic)

    if expected_event_type is None:
        return _invalid("INVALID_SCHEMA")

    if value is None or len(value) > MAX_RECORD_BYTES:
        return _invalid("DESERIALIZATION_FAILED")

    try:
        event = json.loads(
            value.decode("utf-8"),
            object_pairs_hook=_unique_object,
            parse_constant=_reject_constant,
        )

        json.dumps(
            event,
            ensure_ascii=False,
            allow_nan=False,
        ).encode("utf-8")

    except (ValueError, RecursionError):
        return _invalid("DESERIALIZATION_FAILED")

    try:
        validate_event(
            event,
            expected_event_type=expected_event_type,
        )

    except EventValidationError as error:
        return _invalid(error.code)

    expected_key = event_partition_key(event).encode("utf-8")

    if key != expected_key:
        return _invalid("INVALID_SCHEMA")

    if expected_event_type == "stream.snapshot":
        viewer_count = event["payload"]["viewer_count"]

        if viewer_count is not None:
            if viewer_count > MAX_VIEWER_COUNT:
                return _invalid("INVALID_SCHEMA")

            event["payload"]["viewer_count"] = int(viewer_count)

    return DecodedRecord(
        event=event,
        error_code=None,
    )
