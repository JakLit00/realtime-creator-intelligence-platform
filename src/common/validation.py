import json
from datetime import datetime, timedelta
from functools import cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

CONTRACTS_DIR = Path(__file__).resolve().parents[2] / "contracts"

SCHEMA_FILES = {
    "chat.signal": "chat_signal.v1.json",
    "stream.snapshot": "stream_snapshot.v1.json",
    "source.health": "source_health.v1.json",
    "dead.letter": "dead_letter.v1.json",
}

CLOCK_SKEW_TOLERANCE = timedelta(seconds=5)


class EventValidationError(ValueError):
    def __init__(self, code: str, message: str) -> None:
        self.code = code
        super().__init__(message)


@cache
def get_validators() -> dict[str, Draft202012Validator]:
    validators = {}

    for event_type, filename in SCHEMA_FILES.items():
        schema = json.loads((CONTRACTS_DIR / filename).read_text(encoding="utf-8"))

        Draft202012Validator.check_schema(schema)

        validators[event_type] = Draft202012Validator(
            schema,
            format_checker=Draft202012Validator.FORMAT_CHECKER,
        )

    return validators


def validate_timestamps(event: dict[str, Any]) -> None:
    event_time = datetime.fromisoformat(event["event_time"])
    ingested_at = datetime.fromisoformat(event["ingested_at"])
    payload = event["payload"]

    if event_time > ingested_at + CLOCK_SKEW_TOLERANCE:
        raise EventValidationError(
            "INVALID_TIMESTAMP",
            "Event time exceeds ingestion time tolerance.",
        )

    if event["event_type"] == "stream.snapshot":
        if payload["started_at"] is not None:
            started_at = datetime.fromisoformat(payload["started_at"])

            if started_at > event_time:
                raise EventValidationError(
                    "INVALID_TIMESTAMP",
                    "Stream start exceeds observation time.",
                )

    if event["event_type"] == "source.health":
        gap_start = datetime.fromisoformat(payload["gap_start"])

        if gap_start > event_time:
            raise EventValidationError(
                "INVALID_TIMESTAMP",
                "Gap start exceeds event time.",
            )

        if payload["gap_end"] is not None:
            gap_end = datetime.fromisoformat(payload["gap_end"])

            if gap_end < gap_start or gap_end > event_time:
                raise EventValidationError(
                    "INVALID_TIMESTAMP",
                    "Invalid source gap interval.",
                )


def validate_event(
    event: object,
    *,
    expected_event_type: str | None = None,
) -> None:
    if not isinstance(event, dict):
        raise EventValidationError(
            "INVALID_SCHEMA",
            "Event must be a JSON object.",
        )

    version = event.get("schema_version")

    if type(version) is not int or version != 1:
        raise EventValidationError(
            "UNSUPPORTED_SCHEMA_VERSION",
            "Unsupported event schema version.",
        )

    event_type = event.get("event_type")

    if not isinstance(event_type, str) or event_type not in SCHEMA_FILES:
        raise EventValidationError(
            "INVALID_SCHEMA",
            "Unsupported event type.",
        )

    if expected_event_type is not None and event_type != expected_event_type:
        raise EventValidationError(
            "INVALID_SCHEMA",
            "Unexpected event type.",
        )

    try:
        json.dumps(event, allow_nan=False)
    except (TypeError, ValueError):
        raise EventValidationError(
            "INVALID_SCHEMA",
            "Event contains invalid JSON values.",
        ) from None

    validator = get_validators()[event_type]

    if not validator.is_valid(event):
        raise EventValidationError(
            "INVALID_SCHEMA",
            "Event does not conform to its data contract.",
        )

    validate_timestamps(event)
