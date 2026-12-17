import json
import sys
import tempfile
from time import monotonic, sleep
from urllib.parse import urlencode
from urllib.request import urlopen

from pyspark.sql import DataFrame

from src.common.metrics_http import serve_metrics
from src.streaming.main import (
    create_spark_session,
    refresh_query_metrics,
)
from src.streaming.metrics import STREAMING_REGISTRY

EXPECTED_RECORDS = 6


def metric_value(name: str) -> float | None:
    return STREAMING_REGISTRY.get_sample_value(
        f"creator_streaming_{name}",
        {"query": "chat"},
    )


def prometheus_value(query: str) -> float | None:
    parameters = urlencode({"query": query})

    url = f"http://prometheus:9090/api/v1/query?{parameters}"

    with urlopen(url, timeout=5) as response:
        payload = json.load(response)

    results = payload["data"]["result"]

    if not results:
        return None

    return float(results[0]["value"][1])


def main() -> None:
    topic = sys.argv[1]

    if not topic.startswith("creator.smoke.metrics."):
        raise ValueError("Only isolated metrics test topics are supported.")

    spark = create_spark_session()

    processed_rows: list[int] = []

    def consume_batch(
        batch: DataFrame,
        batch_id: int,
    ) -> None:
        processed_rows.append(batch.count())

    try:
        with (
            tempfile.TemporaryDirectory(
                dir="/app/checkpoints",
                prefix="metrics-smoke-",
            ) as checkpoint,
            serve_metrics(STREAMING_REGISTRY) as port,
        ):
            print("Metrics endpoint port:", port)

            query = (
                spark.readStream.format("kafka")
                .option(
                    "kafka.bootstrap.servers",
                    "kafka:9092",
                )
                .option("subscribe", topic)
                .option("startingOffsets", "earliest")
                .option("maxOffsetsPerTrigger", "2")
                .load()
                .writeStream.queryName("creator-chat-v1")
                .option(
                    "checkpointLocation",
                    checkpoint,
                )
                .trigger(processingTime="5 seconds")
                .foreachBatch(consume_batch)
                .start()
            )

            try:
                positive_lag_detected = False
                zero_lag_detected = False
                maximum_lag = 0.0

                deadline = monotonic() + 120

                while monotonic() < deadline:
                    assert query.isActive

                    refresh_query_metrics([query])

                    lag = metric_value("kafka_offset_lag")

                    if lag is not None:
                        if lag > 0:
                            positive_lag_detected = True
                            maximum_lag = max(maximum_lag, lag)

                        if lag == 0 and sum(processed_rows) == EXPECTED_RECORDS:
                            zero_lag_detected = True

                    if positive_lag_detected and zero_lag_detected:
                        break

                    sleep(0.25)

                assert positive_lag_detected
                print("PASS: Positive Kafka offset lag")

                assert zero_lag_detected
                print("PASS: Kafka offset lag recovery")

                assert sum(processed_rows) == EXPECTED_RECORDS
                print("PASS: Source record reconciliation")

                assert metric_value("query_active") == 1
                print("PASS: Active query monitoring")

                assert metric_value("progress_available") == 1
                print("PASS: Structured Streaming progress")

                with urlopen(
                    f"http://127.0.0.1:{port}/metrics",
                    timeout=5,
                ) as response:
                    output = response.read().decode("utf-8")

                assert 'creator_streaming_kafka_offset_lag{query="chat"} 0.0' in output

                print("PASS: Metrics HTTP exposition")

                deadline = monotonic() + 45
                scraped = False

                while monotonic() < deadline:
                    refresh_query_metrics([query])

                    available = prometheus_value('up{job="streaming"}')

                    active = prometheus_value(
                        'creator_streaming_query_active{job="streaming",query="chat"}'
                    )

                    if available == 1 and active == 1:
                        scraped = True
                        break

                    sleep(2)

                assert scraped
                print("PASS: Prometheus scraping")

                print("Processed records:", sum(processed_rows))
                print("Maximum observed offset lag:", maximum_lag)
                print("Final offset lag:", metric_value("kafka_offset_lag"))

            finally:
                query.stop()
                refresh_query_metrics([query])

            assert metric_value("query_active") == 0

            print("PASS: Query shutdown monitoring")

    finally:
        spark.stop()

    print("Spark monitoring integration: PASS")


if __name__ == "__main__":
    main()
