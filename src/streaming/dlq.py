from pyspark.sql import DataFrame
from pyspark.sql import functions as F

from src.common.topics import INPUT_TOPIC_TYPES
from src.streaming.event_time import select_rejected_events

DLQ_ID_NAMESPACE = "creator-streaming-dlq-v1"


def build_dlq_records(
    decoded: DataFrame,
    *,
    source: str,
) -> DataFrame:
    if source not in {"twitch", "synthetic"}:
        raise ValueError("Unsupported DLQ source.")

    rejected = select_rejected_events(decoded)

    topic_types = F.create_map(
        *[F.lit(value) for item in INPUT_TOPIC_TYPES.items() for value in item]
    )

    event_id = F.sha2(
        F.concat_ws(
            "|",
            F.lit(DLQ_ID_NAMESPACE),
            F.col("kafka_topic"),
            F.col("kafka_partition").cast("string"),
            F.col("kafka_offset").cast("string"),
        ),
        256,
    )

    observed_at = F.current_timestamp()

    payload = F.struct(
        F.lit("STREAMING").alias("component"),
        F.col("error_code"),
        F.lit(None).cast("string").alias("original_event_id"),
        F.element_at(
            topic_types,
            F.col("kafka_topic"),
        ).alias("original_event_type"),
        F.lit(0).alias("retry_count"),
        F.col("kafka_topic"),
        F.col("kafka_partition"),
        F.col("kafka_offset"),
    )

    event = F.struct(
        F.lit(1).alias("schema_version"),
        event_id.alias("event_id"),
        F.lit("dead.letter").alias("event_type"),
        observed_at.alias("event_time"),
        observed_at.alias("ingested_at"),
        F.lit(source).alias("source"),
        F.lit(None).cast("string").alias("channel_id"),
        F.lit(None).cast("string").alias("stream_id"),
        payload.alias("payload"),
    )

    return rejected.select(
        event_id.alias("key"),
        F.to_json(
            event,
            options={
                "ignoreNullFields": "false",
                "timeZone": "UTC",
                "timestampFormat": "yyyy-MM-dd'T'HH:mm:ss.SSSSSSXXX",
            },
        ).alias("value"),
    )
