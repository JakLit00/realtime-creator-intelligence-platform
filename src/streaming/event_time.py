from pyspark.sql import DataFrame
from pyspark.sql import functions as F

EVENT_WATERMARK = "2 minutes"

DEDUPLICATION_KEYS = (
    "source",
    "event_type",
    "event_id",
)

KAFKA_METADATA_COLUMNS = (
    "kafka_topic",
    "kafka_partition",
    "kafka_offset",
    "kafka_timestamp",
)


def select_valid_events(decoded: DataFrame) -> DataFrame:
    return decoded.filter(F.col("event").isNotNull() & F.col("error_code").isNull()).select(
        *KAFKA_METADATA_COLUMNS,
        "event.*",
    )


def select_rejected_events(decoded: DataFrame) -> DataFrame:
    return decoded.filter(F.col("error_code").isNotNull()).select(
        *KAFKA_METADATA_COLUMNS,
        "error_code",
    )


def deduplicate_events(events: DataFrame) -> DataFrame:
    if not events.isStreaming:
        raise ValueError("A streaming DataFrame is required.")

    return events.withWatermark(
        "event_time",
        EVENT_WATERMARK,
    ).dropDuplicatesWithinWatermark(list(DEDUPLICATION_KEYS))
