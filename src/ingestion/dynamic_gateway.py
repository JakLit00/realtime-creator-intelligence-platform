from collections.abc import Iterator
from threading import Event, Lock

from src.common.category_catalog import CategoryCatalog
from src.common.creator_registry import CreatorRegistry
from src.ingestion.config import GatewayConfig, load_hmac_key
from src.ingestion.creator_controller import (
    CreatorController,
    run_discovery,
)
from src.ingestion.discovery import DiscoveryClient
from src.ingestion.dynamic_recovery import run_dynamic_eventsub
from src.ingestion.gap_recovery import load_previous_gaps
from src.ingestion.gateway import (
    EventRecord,
    ModerationHandler,
    chat_events,
    coordinate_workers,
)
from src.ingestion.helix import HelixClient
from src.ingestion.helix_worker import run_helix
from src.ingestion.producer import KafkaProducer
from src.ingestion.token_manager import TokenManager
from src.nlp.runtime import (
    NlpRuntime,
    refresh_registry,
)


class MonitoredChannels:
    def __init__(self) -> None:
        self._channels: tuple[str, ...] = ()

        self._lock = Lock()

    def update(
        self,
        channel_ids: tuple[str, ...],
    ) -> None:
        with self._lock:
            self._channels = tuple(channel_ids)

    def get(self) -> tuple[str, ...]:
        with self._lock:
            return self._channels


def run_dynamic_gateway(
    config: GatewayConfig,
    runtime: NlpRuntime,
    moderation_handler: ModerationHandler,
    stop: Event,
) -> None:
    token_manager = TokenManager()

    hmac_key = load_hmac_key()

    previous_gaps = load_previous_gaps()

    print(
        f"Previous open source gaps: {len(previous_gaps)}",
        flush=True,
    )

    discovery_client = DiscoveryClient(
        token_manager,
    )

    helix_client = HelixClient(
        token_manager,
    )

    controller = CreatorController(
        discovery_client,
    )

    creator_registry = CreatorRegistry()

    category_catalog = CategoryCatalog()

    monitored = MonitoredChannels()

    producer = KafkaProducer(
        config.bootstrap_servers,
    )

    def desired_channels() -> tuple[str, ...]:
        snapshot = controller.snapshot()

        if snapshot is None:
            return ()

        return snapshot.plan.channel_ids

    def discovery_source() -> Iterator[EventRecord]:
        run_discovery(
            controller,
            stop,
        )

        return iter(())

    def eventsub_source() -> Iterator[EventRecord]:
        return chat_events(
            None,
            runtime.classifier,
            moderation_handler,
            stop,
            queue_capacity=config.queue_capacity,
            queue_put_timeout=config.queue_put_timeout,
            source_factory=lambda: run_dynamic_eventsub(
                token_manager,
                hmac_key,
                controller,
                creator_registry,
                stop,
                channels_changed=monitored.update,
                previous_gaps=previous_gaps,
            ),
        )

    def helix_source() -> Iterator[EventRecord]:
        return run_helix(
            helix_client,
            [],
            stop,
            poll_interval=config.helix_poll_interval,
            channel_provider=monitored.get,
            category_observer=category_catalog.update,
            previous_gaps=previous_gaps,
        )

    def emote_source() -> Iterator[EventRecord]:
        refresh_registry(
            runtime.registry,
            stop,
            channel_provider=desired_channels,
        )

        return iter(())

    coordinate_workers(
        {
            "discovery": discovery_source,
            "eventsub": eventsub_source,
            "helix": helix_source,
            "emotes": emote_source,
        },
        producer,
        config,
        stop,
    )
