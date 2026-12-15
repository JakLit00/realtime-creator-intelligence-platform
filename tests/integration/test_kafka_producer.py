import json
import os
import time
from datetime import UTC, datetime
from typing import Any
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from src.common.validation import validate_event
from src.ingestion import producer
from src.ingestion.source_health import GapTracker

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_KAFKA_INTEGRATION") != "1",
    reason="Kafka integration tests are disabled.",
)

BOOTSTRAP_SERVERS = "kafka:9092"

EXPECTED_TOPICS = {
    "chat.signal": ("creator.chat.signals.v1", 6),
    "stream.snapshot": ("creator.stream.snapshots.v1", 3),
    "source.health": ("creator.source.health.v1", 1),
    "dead.letter": ("creator.dlq.v1", 1),
}


def build_events() -> list[dict[str, Any]]:
    now = datetime.now(UTC)
    timestamp = now.isoformat().replace("+00:00", "Z")

    def envelope(
        event_type: str,
        payload: dict[str, Any],
    ) -> dict[str, Any]:
        return {
            "schema_version": 1,
            "event_id": uuid4().hex,
            "event_type": event_type,
            "event_time": timestamp,
            "ingested_at": timestamp,
            "source": "synthetic",
            "channel_id": "1001",
            "stream_id": "9001",
            "payload": payload,
        }

    health = GapTracker(
        transport="SYNTHETIC",
        source="synthetic",
    ).open_gap("UNKNOWN", now)

    assert health is not None

    return [
        envelope(
            "chat.signal",
            {
                "intent": "TECHNICAL_ISSUE",
                "topic": "AUDIO",
                "confidence": 0.95,
                "model_version": "integration-test",
            },
        ),
        envelope(
            "stream.snapshot",
            {
                "status": "ONLINE",
                "category_id": "5001",
                "viewer_count": 1500,
                "started_at": timestamp,
            },
        ),
        health,
        envelope(
            "dead.letter",
            {
                "component": "INGESTION",
                "error_code": "INVALID_SCHEMA",
                "original_event_id": uuid4().hex,
                "original_event_type": "chat.signal",
                "retry_count": 0,
            },
        ),
    ]


def test_kafka_producer_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_id = uuid4().hex

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    metadata = admin.list_topics(timeout=10)

    for event_type, (topic, partitions) in EXPECTED_TOPICS.items():
        assert producer.EVENT_TOPICS[event_type] == topic
        assert topic in metadata.topics
        assert metadata.topics[topic].error is None
        assert len(metadata.topics[topic].partitions) == partitions

    print("PASS: Production topic configuration")

    temporary_topics = {
        event_type: f"creator.integration.{run_id}.{event_type}" for event_type in EXPECTED_TOPICS
    }

    created_topics: list[str] = []
    consumer: Consumer | None = None

    try:
        for event_type, topic in temporary_topics.items():
            partitions = EXPECTED_TOPICS[event_type][1]

            futures = admin.create_topics(
                [
                    NewTopic(
                        topic,
                        num_partitions=partitions,
                        replication_factor=1,
                        config={"retention.ms": "600000"},
                    )
                ],
                request_timeout=15,
            )

            futures[topic].result(timeout=20)
            created_topics.append(topic)

        print("PASS: Temporary topics created")

        monkeypatch.setattr(
            producer,
            "EVENT_TOPICS",
            temporary_topics,
        )

        events = build_events()

        expected = {event["event_id"]: event for event in events}

        client = producer.KafkaProducer(BOOTSTRAP_SERVERS)

        for event in events:
            client.publish(event)

        client.flush()

        assert client.enqueued_count == len(events)
        assert client.delivered_count == len(events)
        assert client.failed_count == 0

        print("PASS: Kafka delivery acknowledgments")

        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": f"integration-{run_id}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
            }
        )

        assignments = [
            TopicPartition(topic, partition, 0)
            for event_type, topic in temporary_topics.items()
            for partition in range(EXPECTED_TOPICS[event_type][1])
        ]

        consumer.assign(assignments)

        received: set[str] = set()
        deadline = time.monotonic() + 30

        while len(received) < len(expected) and time.monotonic() < deadline:
            message = consumer.poll(1.0)

            if message is None:
                continue

            assert message.error() is None

            event = json.loads(message.value())
            validate_event(event)

            event_id = event["event_id"]
            event_type = event["event_type"]

            assert event_id in expected
            assert event_id not in received
            assert event == expected[event_id]

            assert message.topic() == temporary_topics[event_type]

            if event_type == "source.health":
                expected_key = event["payload"]["source_session_id"]
            else:
                expected_key = event["channel_id"]

            assert message.key() == expected_key.encode("utf-8")

            received.add(event_id)

            print(f"PASS: Kafka roundtrip {event_type}")

        assert received == set(expected)

    finally:
        try:
            if consumer is not None:
                consumer.close()
        finally:
            if created_topics:
                futures = admin.delete_topics(
                    created_topics,
                    request_timeout=15,
                )

                for future in futures.values():
                    future.result(timeout=20)

                print("PASS: Temporary topic cleanup")
