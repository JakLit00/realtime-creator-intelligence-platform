from typing import Any

DATABASE_NAME = "creator_intelligence"
SCHEMA_VERSION = 1

CHAT_COLLECTION = "chat_windows"
AUDIENCE_COLLECTION = "audience_windows"
HEALTH_COLLECTION = "source_health_gaps"

IDENTIFIER = {
    "bsonType": "string",
    "minLength": 1,
    "maxLength": 128,
}

NULLABLE_IDENTIFIER = {
    **IDENTIFIER,
    "bsonType": ["string", "null"],
}

UTC_DATE = {"bsonType": "date"}

NULLABLE_DATE = {"bsonType": ["date", "null"]}

NON_NEGATIVE_INTEGER = {
    "bsonType": ["int", "long"],
    "minimum": 0,
}

POSITIVE_INTEGER = {
    **NON_NEGATIVE_INTEGER,
    "minimum": 1,
}

NULLABLE_INTEGER = {
    "bsonType": ["int", "long", "null"],
    "minimum": 0,
}

SOURCE = {
    "bsonType": "string",
    "enum": ["twitch", "synthetic"],
}

COMMON_FIELDS = {
    "schema_version": {
        "bsonType": "int",
        "enum": [SCHEMA_VERSION],
    },
    "source": SOURCE,
}

WINDOW_FIELDS = {
    **COMMON_FIELDS,
    "channel_id": IDENTIFIER,
    "window_start": UTC_DATE,
    "window_end": UTC_DATE,
}

INTENT_COUNT_FIELDS = (
    "question_count",
    "content_request_count",
    "technical_issue_count",
    "positive_feedback_count",
    "negative_feedback_count",
    "reaction_count",
    "other_count",
    "unclassified_count",
)

TECHNICAL_COUNT_FIELDS = (
    "technical_audio_count",
    "technical_video_count",
    "technical_connection_count",
    "technical_other_count",
    "technical_topic_unclassified_count",
)

CHAT_FIELDS = {
    **WINDOW_FIELDS,
    "message_count": POSITIVE_INTEGER,
    "classified_count": NON_NEGATIVE_INTEGER,
    "classification_coverage": {
        "bsonType": "double",
        "minimum": 0,
        "maximum": 1,
    },
    **{field: NON_NEGATIVE_INTEGER for field in INTENT_COUNT_FIELDS},
    **{field: NON_NEGATIVE_INTEGER for field in TECHNICAL_COUNT_FIELDS},
}

CHAT_FAREWELL_FIELDS = {
    "farewell_count": NON_NEGATIVE_INTEGER,
    "farewell_evaluated_count": NON_NEGATIVE_INTEGER,
}


AUDIENCE_FIELDS = {
    **WINDOW_FIELDS,
    "stream_id": NULLABLE_IDENTIFIER,
    "snapshot_count": POSITIVE_INTEGER,
    "viewer_sample_count": NON_NEGATIVE_INTEGER,
    "viewer_avg": {
        "bsonType": ["double", "null"],
        "minimum": 0,
    },
    "viewer_min": NULLABLE_INTEGER,
    "viewer_max": NULLABLE_INTEGER,
    "viewer_latest": NULLABLE_INTEGER,
    "first_observed_at": UTC_DATE,
    "last_observed_at": UTC_DATE,
    "category_id": NULLABLE_IDENTIFIER,
    "status": {
        "bsonType": "string",
        "enum": ["ONLINE", "OFFLINE"],
    },
    "stream_started_at": NULLABLE_DATE,
}

HEALTH_FIELDS = {
    **COMMON_FIELDS,
    "event_id": IDENTIFIER,
    "event_time": UTC_DATE,
    "ingested_at": UTC_DATE,
    "channel_id": NULLABLE_IDENTIFIER,
    "stream_id": NULLABLE_IDENTIFIER,
    "gap_id": IDENTIFIER,
    "source_session_id": IDENTIFIER,
    "transport": {
        "bsonType": "string",
        "enum": ["EVENTSUB", "HELIX", "SYNTHETIC"],
    },
    "status": {
        "bsonType": "string",
        "enum": ["GAP_OPEN", "GAP_CLOSED"],
    },
    "reason": {
        "bsonType": "string",
        "enum": [
            "CONNECTION_LOST",
            "KEEPALIVE_TIMEOUT",
            "AUTHENTICATION_FAILED",
            "RATE_LIMITED",
            "API_UNAVAILABLE",
            "SUBSCRIPTION_REVOKED",
            "BACKPRESSURE",
            "PLANNED_SHUTDOWN",
            "UNPLANNED_SHUTDOWN",
            "UNKNOWN",
        ],
    },
    "gap_start": UTC_DATE,
    "gap_end": NULLABLE_DATE,
    "gap_duration_us": NULLABLE_INTEGER,
}


def build_validator(
    fields: dict[str, Any],
) -> dict[str, Any]:
    return {
        "$jsonSchema": {
            "bsonType": "object",
            "additionalProperties": False,
            "required": list(fields),
            "properties": {
                "_id": {"bsonType": "objectId"},
                **fields,
            },
        },
    }


def build_chat_validator() -> dict[str, Any]:
    validator = build_validator(CHAT_FIELDS)

    schema = validator["$jsonSchema"]

    schema["properties"].update(CHAT_FAREWELL_FIELDS)

    schema["dependencies"] = {
        "farewell_count": ["farewell_evaluated_count"],
        "farewell_evaluated_count": ["farewell_count"],
    }

    return validator


COLLECTION_VALIDATORS = {
    CHAT_COLLECTION: build_chat_validator(),
    AUDIENCE_COLLECTION: build_validator(AUDIENCE_FIELDS),
    HEALTH_COLLECTION: build_validator(HEALTH_FIELDS),
}

COLLECTION_INDEXES = {
    CHAT_COLLECTION: [
        (
            "uq_chat_window",
            [
                ("source", 1),
                ("channel_id", 1),
                ("window_start", 1),
            ],
            True,
        ),
    ],
    AUDIENCE_COLLECTION: [
        (
            "uq_audience_window",
            [
                ("source", 1),
                ("channel_id", 1),
                ("window_start", 1),
                ("stream_id", 1),
            ],
            True,
        ),
    ],
    HEALTH_COLLECTION: [
        (
            "uq_source_gap",
            [
                ("source", 1),
                ("gap_id", 1),
            ],
            True,
        ),
        (
            "ix_source_gap_time",
            [
                ("source", 1),
                ("gap_start", -1),
            ],
            False,
        ),
    ],
}
