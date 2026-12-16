import logging
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession
from pyspark.sql import functions as F
from pyspark.sql.streaming import DataStreamWriter, StreamingQuery

from src.common.topics import EVENT_TOPICS
from src.streaming.audience_aggregates import aggregate_audience_windows
from src.streaming.chat_aggregates import aggregate_chat_windows
from src.streaming.dlq import build_dlq_records
from src.streaming.event_time import (
    deduplicate_events,
    select_valid_events,
)
from src.streaming.source import (
    MAX_OFFSETS_PER_TRIGGER,
    decode_kafka_dataframe,
    read_kafka_source,
)
from src.streaming.source_health import project_source_health

LOGGER = logging.getLogger(__name__)

TRIGGER_INTERVAL = "5 seconds"

CHECKPOINT_NAMES = {
    "chat": "chat.v1",
    "audience": "audience.v1",
    "source_health": "source-health.v1",
    "dlq": "dlq.v1",
}

BatchSink = Callable[[DataFrame, int], None]


@dataclass(frozen=True)
class StreamingConfig:
    bootstrap_servers: str = "kafka:9092"
    source: str = "twitch"
    checkpoint_root: Path = Path("/app/checkpoints/pipeline-v1")
    max_offsets_per_trigger: int = MAX_OFFSETS_PER_TRIGGER

    def __post_init__(self) -> None:
        if self.source not in {"twitch", "synthetic"}:
            raise ValueError("Unsupported streaming source.")

        if self.max_offsets_per_trigger <= 0:
            raise ValueError("Maximum offsets must be positive.")

        if not self.checkpoint_root.is_absolute():
            raise ValueError("Checkpoint root must be absolute.")

    def checkpoint_path(self, name: str) -> Path:
        return self.checkpoint_root / CHECKPOINT_NAMES[name]


@dataclass(frozen=True)
class StreamingFrames:
    chat: DataFrame
    audience: DataFrame
    source_health: DataFrame
    dlq: DataFrame


@dataclass(frozen=True)
class StreamingSinks:
    chat: BatchSink
    audience: BatchSink
    source_health: BatchSink


def project_pipeline_frames(
    chat_decoded: DataFrame,
    audience_decoded: DataFrame,
    health_decoded: DataFrame,
    dlq_decoded: DataFrame,
    *,
    source: str,
) -> StreamingFrames:
    chat_events = select_valid_events(chat_decoded).filter(F.col("event_type") == "chat.signal")

    audience_events = select_valid_events(audience_decoded).filter(
        F.col("event_type") == "stream.snapshot"
    )

    health_events = select_valid_events(health_decoded)

    return StreamingFrames(
        chat=aggregate_chat_windows(deduplicate_events(chat_events)),
        audience=aggregate_audience_windows(deduplicate_events(audience_events)),
        source_health=project_source_health(health_events),
        dlq=build_dlq_records(
            dlq_decoded,
            source=source,
        ),
    )


def build_streaming_frames(
    spark: SparkSession,
    config: StreamingConfig,
) -> StreamingFrames:
    def decode_topic(topic: str) -> DataFrame:
        records = read_kafka_source(
            spark,
            config.bootstrap_servers,
            config.max_offsets_per_trigger,
            topics=(topic,),
        )

        return decode_kafka_dataframe(records)

    all_records = read_kafka_source(
        spark,
        config.bootstrap_servers,
        config.max_offsets_per_trigger,
    )

    return project_pipeline_frames(
        decode_topic(EVENT_TOPICS["chat.signal"]),
        decode_topic(EVENT_TOPICS["stream.snapshot"]),
        decode_topic(EVENT_TOPICS["source.health"]),
        decode_kafka_dataframe(all_records),
        source=config.source,
    )


def _configure_writer(
    frame: DataFrame,
    config: StreamingConfig,
    name: str,
    *,
    available_now: bool,
) -> DataStreamWriter:
    writer = (
        frame.writeStream.queryName(f"creator-{name}-v1")
        .outputMode("append")
        .option(
            "checkpointLocation",
            str(config.checkpoint_path(name)),
        )
    )

    if available_now:
        return writer.trigger(availableNow=True)

    return writer.trigger(processingTime=TRIGGER_INTERVAL)


def stop_queries(
    queries: list[StreamingQuery],
) -> None:
    for query in reversed(queries):
        try:
            if query.isActive:
                query.stop()
        except Exception:
            LOGGER.exception(
                "Failed to stop streaming query: %s",
                query.name,
            )


def start_pipeline(
    frames: StreamingFrames,
    sinks: StreamingSinks,
    config: StreamingConfig,
    *,
    available_now: bool = False,
    dlq_topic: str = EVENT_TOPICS["dead.letter"],
) -> list[StreamingQuery]:
    config.checkpoint_root.mkdir(
        parents=True,
        exist_ok=True,
    )

    queries: list[StreamingQuery] = []

    try:
        for name, frame, sink in (
            ("chat", frames.chat, sinks.chat),
            ("audience", frames.audience, sinks.audience),
            ("source_health", frames.source_health, sinks.source_health),
        ):
            query = (
                _configure_writer(
                    frame,
                    config,
                    name,
                    available_now=available_now,
                )
                .foreachBatch(sink)
                .start()
            )

            queries.append(query)

        dlq_query = (
            _configure_writer(
                frames.dlq,
                config,
                "dlq",
                available_now=available_now,
            )
            .format("kafka")
            .option(
                "kafka.bootstrap.servers",
                config.bootstrap_servers,
            )
            .option("topic", dlq_topic)
            .option("kafka.acks", "all")
            .option("kafka.enable.idempotence", "true")
            .start()
        )

        queries.append(dlq_query)

        return queries

    except BaseException:
        stop_queries(queries)
        raise
