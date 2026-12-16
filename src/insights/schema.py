from src.insights.detector import METRIC_POLICIES
from src.serving.schema import (
    IDENTIFIER,
    NULLABLE_IDENTIFIER,
    NULLABLE_INTEGER,
    POSITIVE_INTEGER,
    UTC_DATE,
    WINDOW_FIELDS,
    build_validator,
)

ANOMALIES_COLLECTION = "detected_anomalies"
INSIGHTS_COLLECTION = "generated_insights"

HASH_IDENTIFIER = {
    "bsonType": "string",
    "pattern": "^[a-f0-9]{64}$",
}

NON_NEGATIVE_DOUBLE = {
    "bsonType": "double",
    "minimum": 0,
}

EVALUATION_FIELDS = {
    **WINDOW_FIELDS,
    "group_id": HASH_IDENTIFIER,
    "stream_id": NULLABLE_IDENTIFIER,
    "window_kind": {
        "bsonType": "string",
        "enum": ["chat", "audience"],
    },
    "detector_version": IDENTIFIER,
}

ANOMALY_FIELDS = {
    **EVALUATION_FIELDS,
    "anomaly_id": HASH_IDENTIFIER,
    "metric": {
        "bsonType": "string",
        "enum": sorted(METRIC_POLICIES),
    },
    "direction": {
        "bsonType": "string",
        "enum": ["INCREASE", "DECREASE"],
    },
    "observed_value": NON_NEGATIVE_DOUBLE,
    "baseline_value": NON_NEGATIVE_DOUBLE,
    "deviation": {
        "bsonType": "double",
    },
    "threshold": NON_NEGATIVE_DOUBLE,
    "score": {
        "bsonType": "double",
        "minimum": 1,
    },
    "baseline_size": POSITIVE_INTEGER,
    "sample_size": NULLABLE_INTEGER,
    "detected_at": UTC_DATE,
}

INSIGHT_FIELDS = {
    **EVALUATION_FIELDS,
    "insight_id": HASH_IDENTIFIER,
    "anomaly_ids": {
        "bsonType": "array",
        "minItems": 1,
        "maxItems": 32,
        "uniqueItems": True,
        "items": HASH_IDENTIFIER,
    },
    "model": IDENTIFIER,
    "prompt_version": IDENTIFIER,
    "summary": {
        "bsonType": "string",
        "minLength": 1,
        "maxLength": 600,
    },
    "suggested_action": {
        "bsonType": "string",
        "minLength": 1,
        "maxLength": 400,
    },
    "generated_at": UTC_DATE,
}

INSIGHTS_VALIDATORS = {
    ANOMALIES_COLLECTION: build_validator(
        ANOMALY_FIELDS,
    ),
    INSIGHTS_COLLECTION: build_validator(
        INSIGHT_FIELDS,
    ),
}

INSIGHTS_INDEXES = {
    ANOMALIES_COLLECTION: [
        (
            "uq_anomaly_id",
            [
                ("anomaly_id", 1),
            ],
            True,
        ),
        (
            "uq_anomaly_group_metric",
            [
                ("group_id", 1),
                ("metric", 1),
            ],
            True,
        ),
        (
            "ix_anomaly_channel_time",
            [
                ("source", 1),
                ("channel_id", 1),
                ("window_start", -1),
            ],
            False,
        ),
    ],
    INSIGHTS_COLLECTION: [
        (
            "uq_insight_id",
            [
                ("insight_id", 1),
            ],
            True,
        ),
        (
            "ix_insight_group_time",
            [
                ("group_id", 1),
                ("generated_at", -1),
            ],
            False,
        ),
        (
            "ix_insight_channel_time",
            [
                ("source", 1),
                ("channel_id", 1),
                ("window_start", -1),
            ],
            False,
        ),
    ],
}
