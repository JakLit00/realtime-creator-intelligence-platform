from pyspark.sql import DataFrame
from pyspark.sql import functions as F


def project_source_health(events: DataFrame) -> DataFrame:
    health = events.filter(F.col("event_type") == "source.health")

    return health.select(
        "source",
        "event_id",
        "event_time",
        "ingested_at",
        "channel_id",
        "stream_id",
        F.col("payload.gap_id").alias("gap_id"),
        F.col("payload.source_session_id").alias("source_session_id"),
        F.col("payload.transport").alias("transport"),
        F.col("payload.status").alias("status"),
        F.col("payload.reason").alias("reason"),
        F.col("payload.gap_start").alias("gap_start"),
        F.col("payload.gap_end").alias("gap_end"),
        (F.unix_micros(F.col("payload.gap_end")) - F.unix_micros(F.col("payload.gap_start"))).alias(
            "gap_duration_us"
        ),
    )
