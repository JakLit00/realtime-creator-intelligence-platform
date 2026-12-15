from collections.abc import Callable, Generator, Iterator
from datetime import UTC, datetime
from queue import Empty, Full, Queue, SimpleQueue
from threading import Event, Thread
from typing import Any

from src.common.validation import validate_event
from src.ingestion.chat import ChatMessage
from src.ingestion.config import GatewayConfig, load_hmac_key
from src.ingestion.events import Classification, build_chat_signal
from src.ingestion.eventsub_client import (
    EventSubClient,
    ModerationNotice,
)
from src.ingestion.helix import HelixClient
from src.ingestion.helix_worker import run_helix
from src.ingestion.producer import KafkaProducer
from src.ingestion.recovery import run_eventsub
from src.ingestion.token_manager import TokenManager

type EventRecord = dict[str, Any]
type Classifier = Callable[[str], Classification]
type ModerationHandler = Callable[[ModerationNotice], None]
type EventSource = Callable[[], Iterator[EventRecord]]


class GatewayError(RuntimeError):
    pass


class GatewayBackpressure(GatewayError):
    pass


def chat_events(
    client: EventSubClient,
    classifier: Classifier,
    moderation_handler: ModerationHandler,
    stop: Event,
) -> Iterator[EventRecord]:
    items = run_eventsub(client, stop)

    try:
        for item in items:
            if isinstance(item, ChatMessage):
                ingested_at = datetime.now(UTC)

                classification = classifier(item.text)

                yield build_chat_signal(
                    item,
                    classification,
                    ingested_at,
                )

            elif isinstance(item, ModerationNotice):
                moderation_handler(item)

            else:
                yield item

    finally:
        if isinstance(items, Generator):
            items.close()


def coordinate_workers(
    sources: dict[str, EventSource],
    producer: KafkaProducer,
    config: GatewayConfig,
    stop: Event,
) -> None:
    pending: Queue[EventRecord] = Queue(maxsize=config.queue_capacity)

    failures: SimpleQueue[str] = SimpleQueue()

    def worker(
        name: str,
        source: EventSource,
    ) -> None:
        try:
            events = source()

            try:
                for event in events:
                    validate_event(event)

                    try:
                        pending.put(
                            event,
                            timeout=config.queue_put_timeout,
                        )

                    except Full:
                        raise GatewayBackpressure("Gateway queue is full.") from None

            finally:
                if isinstance(events, Generator):
                    events.close()

            if not stop.is_set():
                failures.put(f"{name}: UNEXPECTED_EXIT")
                stop.set()

        except GatewayBackpressure:
            failures.put(f"{name}: BACKPRESSURE")
            stop.set()

        except Exception:
            failures.put(f"{name}: WORKER_FAILED")
            stop.set()

    threads = [
        Thread(
            target=worker,
            args=(name, source),
            name=name,
            daemon=False,
        )
        for name, source in sources.items()
    ]

    started: list[Thread] = []
    publication_failed = False

    try:
        for thread in threads:
            thread.start()
            started.append(thread)

        while any(thread.is_alive() for thread in started) or not pending.empty():
            try:
                event = pending.get(timeout=config.kafka_poll_interval)

            except Empty:
                producer.poll()
                continue

            producer.publish(event)

    except Exception:
        publication_failed = True
        stop.set()

    finally:
        stop.set()

        for thread in started:
            thread.join()

        try:
            producer.flush()

        except Exception:
            publication_failed = True

    if publication_failed:
        raise GatewayError("Kafka publication or shutdown failed.") from None

    if not failures.empty():
        raise GatewayError(failures.get_nowait()) from None


def run_gateway(
    config: GatewayConfig,
    classifier: Classifier,
    moderation_handler: ModerationHandler,
    stop: Event,
) -> None:
    token_manager = TokenManager()
    hmac_key = load_hmac_key()

    eventsub_client = EventSubClient(
        token_manager,
        list(config.channel_ids),
        hmac_key,
    )

    helix_client = HelixClient(token_manager)

    producer = KafkaProducer(config.bootstrap_servers)

    def eventsub_source() -> Iterator[EventRecord]:
        return chat_events(
            eventsub_client,
            classifier,
            moderation_handler,
            stop,
        )

    def helix_source() -> Iterator[EventRecord]:
        return run_helix(
            helix_client,
            list(config.channel_ids),
            stop,
            poll_interval=config.helix_poll_interval,
        )

    coordinate_workers(
        {
            "eventsub": eventsub_source,
            "helix": helix_source,
        },
        producer,
        config,
        stop,
    )
