from collections.abc import Iterator
from datetime import UTC, datetime
from threading import Event
from typing import Any

from src.ingestion.chat import ChatExtractionError, ChatMessage
from src.ingestion.eventsub import (
    EventSubDisconnected,
    EventSubError,
    EventSubFrame,
    EventSubTimeout,
)
from src.ingestion.eventsub_client import (
    EventSubClient,
    ModerationNotice,
    SubscriptionRevoked,
)
from src.ingestion.oauth import OAuthError, OAuthHTTPError
from src.ingestion.retry import (
    is_retryable_http_status,
    retry_delay,
)
from src.ingestion.source_health import GapTracker, shutdown_gap_reason
from src.ingestion.subscriptions import (
    SubscriptionError,
    SubscriptionHTTPError,
)

MAX_CONSECUTIVE_FAILURES = 8

type RecoveryItem = ChatMessage | ModerationNotice | dict[str, Any]


def failure_policy(
    error: Exception,
) -> tuple[str, bool, int | None]:
    if isinstance(error, SubscriptionRevoked):
        return "SUBSCRIPTION_REVOKED", False, None

    if isinstance(error, EventSubTimeout):
        return "KEEPALIVE_TIMEOUT", True, None

    if isinstance(error, EventSubDisconnected):
        return "CONNECTION_LOST", True, None

    if isinstance(error, (SubscriptionHTTPError, OAuthHTTPError)):
        status = error.status_code

        if status == 429:
            return (
                "RATE_LIMITED",
                True,
                getattr(error, "rate_limit_reset", None),
            )

        if status in {401, 403}:
            return "AUTHENTICATION_FAILED", False, None

        return (
            "API_UNAVAILABLE",
            is_retryable_http_status(status),
            None,
        )

    if isinstance(error, OAuthError):
        return "AUTHENTICATION_FAILED", False, None

    if isinstance(error, SubscriptionError):
        return "API_UNAVAILABLE", False, None

    return "UNKNOWN", False, None


def run_eventsub(
    client: EventSubClient,
    stop: Event,
    *,
    max_failures: int = MAX_CONSECUTIVE_FAILURES,
) -> Iterator[RecoveryItem]:
    if max_failures < 1:
        raise ValueError("Invalid failure limit.")

    tracker = GapTracker("EVENTSUB")
    failures = 0
    last_contact: datetime | None = None

    while not stop.is_set():
        try:
            with client.open_session() as active:
                last_contact = datetime.now(UTC)

                closed = tracker.close_gap(last_contact)

                if closed is not None:
                    yield closed

                while not stop.is_set():
                    result = client.receive(active)

                    if isinstance(result, EventSubFrame):
                        buffered = client.reconnect(active, result)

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
            reason, retryable, reset = failure_policy(error)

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

            if getattr(error, "status_code", None) == 503:
                if failures >= 2:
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
