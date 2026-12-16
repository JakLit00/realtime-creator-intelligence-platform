import logging

from pyspark.sql import DataFrame

from src.serving.mongo_sink import MongoServingSink
from src.serving.schema import (
    AUDIENCE_COLLECTION,
    CHAT_COLLECTION,
    HEALTH_COLLECTION,
)
from src.streaming.pipeline import BatchSink, StreamingSinks

LOGGER = logging.getLogger(__name__)


def create_batch_sink(
    sink: MongoServingSink,
    collection_name: str,
) -> BatchSink:
    def write_batch(
        batch: DataFrame,
        batch_id: int,
    ) -> None:
        processed = sink.write(
            collection_name,
            (
                row.asDict(recursive=True)
                for row in batch.toLocalIterator(
                    prefetchPartitions=False,
                )
            ),
        )

        LOGGER.info(
            "MongoDB batch completed: collection=%s batch_id=%d rows=%d",
            collection_name,
            batch_id,
            processed,
        )

    return write_batch


def build_mongo_sinks(
    sink: MongoServingSink,
) -> StreamingSinks:
    return StreamingSinks(
        chat=create_batch_sink(
            sink,
            CHAT_COLLECTION,
        ),
        audience=create_batch_sink(
            sink,
            AUDIENCE_COLLECTION,
        ),
        source_health=create_batch_sink(
            sink,
            HEALTH_COLLECTION,
        ),
    )
