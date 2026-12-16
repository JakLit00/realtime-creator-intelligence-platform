from pyspark.sql import DataFrame
from pyspark.sql import functions as F

AUDIENCE_WINDOW_DURATION = "1 minute"


def aggregate_audience_windows(events: DataFrame) -> DataFrame:
    snapshots = events.filter(F.col("event_type") == "stream.snapshot")

    viewer_count = F.col("payload.viewer_count")

    observation_order = F.struct(
        F.col("event_time"),
        F.col("event_id"),
    )

    aggregated = snapshots.groupBy(
        "source",
        "channel_id",
        "stream_id",
        F.window(
            "event_time",
            AUDIENCE_WINDOW_DURATION,
        ).alias("window"),
    ).agg(
        F.count("*").alias("snapshot_count"),
        F.count(viewer_count).alias("viewer_sample_count"),
        F.avg(viewer_count).alias("viewer_avg"),
        F.min(viewer_count).alias("viewer_min"),
        F.max(viewer_count).alias("viewer_max"),
        F.min("event_time").alias("first_observed_at"),
        F.max("event_time").alias("last_observed_at"),
        F.max_by(
            F.col("payload"),
            observation_order,
        ).alias("latest_payload"),
    )

    return aggregated.select(
        "source",
        "channel_id",
        "stream_id",
        F.col("window.start").alias("window_start"),
        F.col("window.end").alias("window_end"),
        "snapshot_count",
        "viewer_sample_count",
        "viewer_avg",
        "viewer_min",
        "viewer_max",
        F.col("latest_payload.viewer_count").alias("viewer_latest"),
        "first_observed_at",
        "last_observed_at",
        F.col("latest_payload.category_id").alias("category_id"),
        F.col("latest_payload.status").alias("status"),
        F.col("latest_payload.started_at").alias("stream_started_at"),
    )
