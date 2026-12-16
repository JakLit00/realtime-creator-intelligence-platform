import json
import os
from datetime import UTC, datetime
from functools import partial
from threading import Event
from time import monotonic
from unittest.mock import Mock, patch
from uuid import uuid4

import pytest
from confluent_kafka import Consumer, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic

from src.common.validation import validate_event
from src.ingestion import gateway, producer
from src.ingestion.chat import ChatFragment, ChatMessage
from src.ingestion.config import GatewayConfig
from src.ingestion.events import build_chat_signal
from src.ingestion.source_health import utc_timestamp
from src.nlp.runtime import initialize_nlp

pytestmark = pytest.mark.skipif(
    os.getenv("RUN_NLP_INTEGRATION") != "1",
    reason="NLP integration tests are disabled.",
)

BOOTSTRAP_SERVERS = "kafka:9092"
CHANNEL_ID = "1001"


def test_nlp_gateway_roundtrip(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with (
        patch(
            "src.nlp.runtime.SevenTVClient.get_global_emotes",
            return_value={},
        ),
        patch(
            "src.nlp.runtime.SevenTVClient.get_channel_emotes",
            return_value={},
        ),
    ):
        runtime = initialize_nlp((CHANNEL_ID,))

    assert len(runtime.cache) == 5895
    assert runtime.cache.usable_count == 866

    print("PASS: NLP runtime initialization")

    timestamp = utc_timestamp(datetime.now(UTC))

    messages = [
        ChatMessage(
            event_id=uuid4().hex,
            channel_id=CHANNEL_ID,
            event_time=timestamp,
            text=text,
        )
        for text in (
            "Your mic is muted",
            "Play Minecraft next",
            "What game is this?",
        )
    ]

    messages.append(
        ChatMessage(
            event_id=uuid4().hex,
            channel_id=CHANNEL_ID,
            event_time=timestamp,
            text="Kappa",
            fragments=(
                ChatFragment(
                    kind="emote",
                    text="Kappa",
                    emote_id="25",
                ),
            ),
        )
    )

    expected_intents = [
        "TECHNICAL_ISSUE",
        "CONTENT_REQUEST",
        "QUESTION",
        "UNCLASSIFIED",
    ]

    run_id = uuid4().hex
    topic = f"creator.integration.nlp.{run_id}"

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
            {
                **producer.EVENT_TOPICS,
                "chat.signal": topic,
            },
        )

        monkeypatch.setattr(
            gateway,
            "run_eventsub",
            Mock(return_value=iter(messages)),
        )

        monkeypatch.setattr(
            gateway,
            "build_chat_signal",
            partial(build_chat_signal, source="synthetic"),
        )

        stop = Event()

        kafka_producer = producer.KafkaProducer(BOOTSTRAP_SERVERS)

        config = GatewayConfig(
            channel_ids=(CHANNEL_ID,),
            bootstrap_servers=BOOTSTRAP_SERVERS,
            queue_capacity=16,
        )

        def source():
            yield from gateway.chat_events(
                Mock(),
                runtime.classifier,
                Mock(),
                stop,
                batch_size=32,
                batch_timeout=0.05,
            )

            stop.set()

        gateway.coordinate_workers(
            {"eventsub": source},
            kafka_producer,
            config,
            stop,
        )

        assert kafka_producer.enqueued_count == len(messages)
        assert kafka_producer.delivered_count == len(messages)
        assert kafka_producer.failed_count == 0

        print("PASS: Kafka delivery acknowledgments")

        consumer = Consumer(
            {
                "bootstrap.servers": BOOTSTRAP_SERVERS,
                "group.id": f"nlp-integration-{run_id}",
                "enable.auto.commit": False,
                "enable.auto.offset.store": False,
                "auto.offset.reset": "earliest",
            }
        )

        partition = TopicPartition(topic, 0, 0)
        consumer.assign([partition])

        received = []
        deadline = monotonic() + 30

        while len(received) < len(messages) and monotonic() < deadline:
            record = consumer.poll(1.0)

            if record is None:
                continue

            assert record.error() is None

            raw = record.value()

            assert record.key() == CHANNEL_ID.encode("utf-8")

            for original in messages:
                assert original.text.encode("utf-8") not in raw

            event = json.loads(raw)

            validate_event(
                event,
                expected_event_type="chat.signal",
            )

            assert event["source"] == "synthetic"

            received.append(event)

        assert len(received) == len(messages)

        _, high_offset = consumer.get_watermark_offsets(
            partition,
            timeout=10,
        )

        assert high_offset == len(messages)

        assert [event["event_id"] for event in received] == [
            message.event_id for message in messages
        ]

        assert [event["payload"]["intent"] for event in received] == expected_intents

        assert received[0]["payload"]["topic"] == "AUDIO"
        assert received[3]["payload"]["confidence"] is None

        print("PASS: Intent classification")
        print("PASS: Technical topic classification")
        print("PASS: Unknown emote handling")
        print("PASS: Message ordering")
        print("PASS: Data contract validation")
        print("PASS: Data minimization")
        print("PASS: Message reconciliation")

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
