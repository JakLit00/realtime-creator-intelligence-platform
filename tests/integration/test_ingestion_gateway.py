import json
import os
import time
from datetime import UTC, datetime, timedelta
from threading import Event
from unittest.mock import MagicMock, Mock
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from src.common.validation import validate_event
from src.ingestion import gateway, producer
from src.ingestion.chat import ChatMessage
from src.ingestion.config import GatewayConfig
from src.ingestion.events import Classification
from src.ingestion.eventsub_client import (
    EventSubClient,
    ModerationNotice,
)
from src.ingestion.helix import HelixClient, LiveStream
from src.ingestion.source_health import utc_timestamp

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_KAFKA_INTEGRATION") != "1",
    reason="Kafka integration tests are disabled.",
)

BOOTSTRAP_SERVERS = "kafka:9092"
CHANNEL_ID = "1001"
PRIVATE_TEXT = "Synthetic private chat content"


def test_ingestion_gateway_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    run_id = uuid4().hex
    topic = f"creator.integration.gateway.{run_id}"

    admin = AdminClient({"bootstrap.servers": BOOTSTRAP_SERVERS})

    admin.create_topics(
        [
            NewTopic(
                topic,
                num_partitions=1,
                replication_factor=1,
                config={"retention.ms": "600000"},
            )
        ],
        request_timeout=15,
    )[topic].result(timeout=20)

    consumer: Consumer | None = None

    try:
        monkeypatch.setattr(
            producer,
            "EVENT_TOPICS",
            {event_type: topic for event_type in producer.EVENT_TOPICS},
        )

        stop = Event()
        helix_called = Event()

        now = datetime.now(UTC)
        event_id = uuid4().hex

        chat_message = ChatMessage(
            event_id=event_id,
            channel_id=CHANNEL_ID,
            event_time=utc_timestamp(now),
            text=PRIVATE_TEXT,
        )

        moderation_notice = ModerationNotice(
            channel_id=CHANNEL_ID,
            event_time=utc_timestamp(now),
            event_type="channel.chat.message_delete",
            target_event_id=event_id,
        )

        stream = LiveStream(
            channel_id=CHANNEL_ID,
            stream_id="9001",
            category_id="5001",
            viewer_count=1500,
            started_at=utc_timestamp(now - timedelta(minutes=10)),
        )

        eventsub_client = Mock(spec=EventSubClient)
        eventsub_client.open_session.return_value = MagicMock()

        helix_client = Mock(spec=HelixClient)

        notifications = iter([chat_message, moderation_notice])

        def receive(active):
            item = next(notifications, None)

            if item is not None:
                return item

            if not helix_called.wait(timeout=10):
                raise RuntimeError("Helix worker synchronization failed.")

            stop.set()
            return None

        def get_streams(channel_ids):
            assert channel_ids == [CHANNEL_ID]

            helix_called.set()

            return {CHANNEL_ID: stream}

        eventsub_client.receive.side_effect = receive
        helix_client.get_streams.side_effect = get_streams

        kafka_producer = producer.KafkaProducer(BOOTSTRAP_SERVERS)

        monkeypatch.setattr(gateway, "TokenManager", Mock())
        monkeypatch.setattr(
            gateway,
            "load_hmac_key",
            Mock(return_value=b"a" * 32),
        )
        monkeypatch.setattr(
            gateway,
            "EventSubClient",
            Mock(return_value=eventsub_client),
        )
        monkeypatch.setattr(
            gateway,
            "HelixClient",
            Mock(return_value=helix_client),
        )
        monkeypatch.setattr(
            gateway,
            "KafkaProducer",
            Mock(return_value=kafka_producer),
        )

        classifier = Mock(
            return_value=Classification(
                intent="TECHNICAL_ISSUE",
                topic="AUDIO",
                confidence=0.95,
                model_version="integration-test",
            )
        )

        moderation_handler = Mock()

        config = GatewayConfig(
            channel_ids=(CHANNEL_ID,),
            bootstrap_servers=BOOTSTRAP_SERVERS,
            queue_capacity=16,
        )

        gateway.run_gateway(
            config,
            classifier,
            moderation_handler,
            stop,
        )

        assert stop.is_set()

        classifier.assert_called_once_with(PRIVATE_TEXT)
        moderation_handler.assert_called_once_with(moderation_notice)

        assert kafka_producer.enqueued_count == 4
        assert kafka_producer.delivered_count == 4
        assert kafka_producer.failed_count == 0

        print("PASS: Worker coordination")
        print("PASS: Classification interface")
        print("PASS: Moderation routing")
        print("PASS: Kafka delivery acknowledgments")

        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": f"gateway-integration-{run_id}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
            }
        )

        consumer.assign([TopicPartition(topic, 0, 0)])

        received = []
        deadline = time.monotonic() + 30

        while len(received) < 4 and time.monotonic() < deadline:
            message = consumer.poll(1.0)

            if message is None:
                continue

            assert message.error() is None

            raw = message.value()

            assert PRIVATE_TEXT.encode("utf-8") not in raw

            event = json.loads(raw)
            validate_event(event)

            received.append(event)

        assert len(received) == 4

        assert len({event["event_id"] for event in received}) == 4

        chat_signals = [event for event in received if event["event_type"] == "chat.signal"]

        snapshots = [event for event in received if event["event_type"] == "stream.snapshot"]

        health_events = [event for event in received if event["event_type"] == "source.health"]

        assert len(chat_signals) == 1
        assert len(snapshots) == 1
        assert len(health_events) == 2

        assert chat_signals[0]["event_id"] == event_id
        assert chat_signals[0]["payload"]["intent"] == "TECHNICAL_ISSUE"

        assert snapshots[0]["payload"]["viewer_count"] == 1500

        assert {event["payload"]["transport"] for event in health_events} == {"EVENTSUB", "HELIX"}

        assert all(event["payload"]["reason"] == "PLANNED_SHUTDOWN" for event in health_events)

        print("PASS: Chat signal roundtrip")
        print("PASS: Stream snapshot roundtrip")
        print("PASS: Source health roundtrip")
        print("PASS: Data minimization")
        print("PASS: Graceful shutdown")

    finally:
        try:
            if consumer is not None:
                consumer.close()
        finally:
            admin.delete_topics(
                [topic],
                request_timeout=15,
            )[topic].result(timeout=20)

            print("PASS: Temporary topic cleanup")
