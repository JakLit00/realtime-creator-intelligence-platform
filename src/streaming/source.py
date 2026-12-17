from datetime import datetime
from typing import Any

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql import types as T

from src.common.topics import INPUT_TOPIC_TYPES
from src.streaming.deserialization import decode_record

MAX_OFFSETS_PER_TRIGGER = 5000

PAYLOAD_SCHEMA = T.StructType(
    [
        T.StructField("intent", T.StringType()),
        T.StructField("topic", T.StringType()),
        T.StructField("confidence", T.DoubleType()),
        T.StructField("model_version", T.StringType()),
        T.StructField("farewell", T.BooleanType(), True),
        T.StructField("status", T.StringType()),
        T.StructField("category_id", T.StringType()),
        T.StructField("viewer_count", T.LongType()),
        T.StructField("started_at", T.TimestampType()),
        T.StructField("gap_id", T.StringType()),
        T.StructField("source_session_id", T.StringType()),
        T.StructField("transport", T.StringType()),
        T.StructField("reason", T.StringType()),
        T.StructField("gap_start", T.TimestampType()),
        T.StructField("gap_end", T.TimestampType()),
    ]
)

EVENT_SCHEMA = T.StructType(
    [
        T.StructField("schema_version", T.IntegerType(), False),
        T.StructField("event_id", T.StringType(), False),
        T.StructField("event_type", T.StringType(), False),
        T.StructField("event_time", T.TimestampType(), False),
        T.StructField("ingested_at", T.TimestampType(), False),
        T.StructField("source", T.StringType(), False),
        T.StructField("channel_id", T.StringType()),
        T.StructField("stream_id", T.StringType()),
        T.StructField("payload", PAYLOAD_SCHEMA, False),
    ]
)

DECODED_SCHEMA = T.StructType(
    [
        T.StructField("event", EVENT_SCHEMA),
        T.StructField("error_code", T.StringType()),
    ]
)


def _decode_row(
    topic: str,
    key: bytes | bytearray | None,
    value: bytes | bytearray | None,
) -> tuple[dict[str, Any] | None, str | None]:
    result = decode_record(topic, key, value)

    if result.event is None:
        return None, result.error_code

    event = result.event.copy()
    payload = event["payload"].copy()

    event["event_time"] = datetime.fromisoformat(event["event_time"])
    event["ingested_at"] = datetime.fromisoformat(event["ingested_at"])

    for field in ("started_at", "gap_start", "gap_end"):
        if payload.get(field) is not None:
            payload[field] = datetime.fromisoformat(payload[field])

    if payload.get("confidence") is not None:
        payload["confidence"] = float(payload["confidence"])

    event["payload"] = payload

    return event, None


def read_kafka_source(
    spark: SparkSession,
    bootstrap_servers: str,
    max_offsets_per_trigger: int = MAX_OFFSETS_PER_TRIGGER,
    *,
    topics: tuple[str, ...] | None = None,
) -> DataFrame:
    if max_offsets_per_trigger <= 0:
        raise ValueError("Maximum offsets per trigger must be positive.")

    selected_topics = tuple(INPUT_TOPIC_TYPES) if topics is None else topics

    if not selected_topics:
        raise ValueError("At least one input topic is required.")

    if len(set(selected_topics)) != len(selected_topics):
        raise ValueError("Duplicate input topics.")

    if any(topic not in INPUT_TOPIC_TYPES for topic in selected_topics):
        raise ValueError("Unsupported input topic.")

    return (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", bootstrap_servers)
        .option("subscribe", ",".join(selected_topics))
        .option("startingOffsets", "earliest")
        .option("failOnDataLoss", "true")
        .option("kafka.allow.auto.create.topics", "false")
        .option("maxOffsetsPerTrigger", str(max_offsets_per_trigger))
        .load()
    )


def decode_kafka_dataframe(records: DataFrame) -> DataFrame:
    decode_udf = F.udf(
        _decode_row,
        returnType=DECODED_SCHEMA,
        useArrow=False,
    )

    decoded = records.select(
        F.col("topic").alias("kafka_topic"),
        F.col("partition").alias("kafka_partition"),
        F.col("offset").alias("kafka_offset"),
        F.col("timestamp").alias("kafka_timestamp"),
        decode_udf(
            F.col("topic"),
            F.col("key"),
            F.col("value"),
        ).alias("decoded"),
    )

    return decoded.select(
        "kafka_topic",
        "kafka_partition",
        "kafka_offset",
        "kafka_timestamp",
        F.col("decoded.event").alias("event"),
        F.col("decoded.error_code").alias("error_code"),
    )
