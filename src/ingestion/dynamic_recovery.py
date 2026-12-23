from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, datetime
from threading import Event
from typing import Any

from src.common.creator_registry import CreatorRegistry
from src.ingestion.chat import ChatExtractionError
from src.ingestion.creator_controller import (
    CreatorController,
    CreatorSnapshot,
)
from src.ingestion.dynamic_eventsub import (
    DynamicEventSubClient,
)
from src.ingestion.eventsub import (
    EventSubError,
    EventSubFrame,
)
from src.ingestion.gap_recovery import close_previous_gaps
from src.ingestion.oauth import OAuthError
from src.ingestion.recovery import (
    MAX_CONSECUTIVE_FAILURES,
    RecoveryItem,
    failure_policy,
)
from src.ingestion.retry import retry_delay
from src.ingestion.source_health import GapTracker, shutdown_gap_reason
from src.ingestion.subscriptions import SubscriptionError
from src.ingestion.token_manager import TokenManager

IDLE_WAIT_SECONDS = 1.0


def register_monitored_creators(
    registry: CreatorRegistry,
    snapshot: CreatorSnapshot,
) -> None:
    registry.register(
        tuple(
            (
                tracked.channel_id,
                tracked.candidate.user_login,
            )
            for tracked in snapshot.plan.tracked
        )
    )


def run_dynamic_eventsub(
    token_manager: TokenManager,
    hmac_key: bytes,
    controller: CreatorController,
    registry: CreatorRegistry,
    stop: Event,
    *,
    max_failures: int = MAX_CONSECUTIVE_FAILURES,
    channels_changed: Callable[
        [tuple[str, ...]],
        None,
    ]
    | None = None,
    previous_gaps: Sequence[Mapping[str, Any]] = (),
) -> Iterator[RecoveryItem]:
    if max_failures < 1:
        raise ValueError("Invalid failure limit.")

    tracker = GapTracker("EVENTSUB")

    failures = 0

    last_contact: datetime | None = None

    reported_channels: tuple[str, ...] = ()

    def publish_channels(
        channels: tuple[str, ...],
    ) -> None:
        nonlocal reported_channels

        if channels == reported_channels:
            return

        if channels_changed is not None:
            channels_changed(channels)

        reported_channels = channels

    while not stop.is_set():
        snapshot = controller.snapshot()

        if snapshot is None or not snapshot.plan.channel_ids:
            last_contact = None

            if snapshot is not None:
                publish_channels(())

            closed = tracker.close_gap(datetime.now(UTC))

            if closed is not None:
                yield closed

            if stop.wait(IDLE_WAIT_SECONDS):
                break

            continue

        client = DynamicEventSubClient(
            token_manager,
            snapshot.plan.channel_ids,
            hmac_key,
        )

        try:
            with client.open_session() as active:
                last_contact = datetime.now(UTC)

                register_monitored_creators(
                    registry,
                    snapshot,
                )

                publish_channels(snapshot.plan.channel_ids)

                applied_revision = snapshot.revision

                yield from close_previous_gaps(
                    previous_gaps,
                    "EVENTSUB",
                    last_contact,
                )

                previous_gaps = ()

                closed = tracker.close_gap(
                    last_contact,
                )

                if closed is not None:
                    yield closed

                while not stop.is_set():
                    current = controller.snapshot()

                    if current is not None and current.revision != applied_revision:
                        desired = current.plan.channel_ids

                        if not desired:
                            last_contact = None
                            failures = 0
                            publish_channels(())
                            break

                        client.reconcile_subscriptions(
                            active,
                            desired,
                        )

                        register_monitored_creators(
                            registry,
                            current,
                        )

                        publish_channels(desired)

                        applied_revision = current.revision

                    result = client.receive(active)

                    if isinstance(result, EventSubFrame):
                        buffered = client.reconnect(
                            active,
                            result,
                        )

                        last_contact = datetime.now(UTC)
                        failures = 0

                        yield from buffered

                        continue

                    last_contact = datetime.now(UTC)
                    failures = 0

                    if result is not None:
                        yield result

        except (
            EventSubError,
            SubscriptionError,
            OAuthError,
            ChatExtractionError,
        ) as error:
            reason, retryable, reset = failure_policy(
                error,
            )

            observed_at = datetime.now(UTC)

            opened = tracker.open_gap(
                reason,
                observed_at,
                gap_start=last_contact or observed_at,
            )

            if opened is not None:
                yield opened

            failures += 1

            if not retryable or failures >= max_failures:
                raise

            if getattr(error, "status_code", None) == 503 and failures >= 2:
                raise

            delay = retry_delay(
                failures - 1,
                rate_limited=reason == "RATE_LIMITED",
                rate_limit_reset=reset,
            )

            if stop.wait(delay):
                break

    if last_contact is not None and not tracker.has_open_gap:
        opened = tracker.open_gap(
            shutdown_gap_reason(stop),
            datetime.now(UTC),
            gap_start=last_contact,
        )

        if opened is not None:
            yield opened
