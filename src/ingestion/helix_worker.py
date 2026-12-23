from collections.abc import Callable, Iterator, Mapping, Sequence
from datetime import UTC, datetime
from threading import Event
from typing import Any

from src.ingestion.events import (
    build_offline_snapshot,
    build_stream_snapshot,
)
from src.ingestion.gap_recovery import close_previous_gaps
from src.ingestion.helix import (
    MAX_CHANNELS,
    POLL_INTERVAL_SECONDS,
    HelixClient,
    HelixError,
    HelixHTTPError,
)
from src.ingestion.oauth import OAuthError, OAuthHTTPError
from src.ingestion.retry import (
    is_retryable_http_status,
    retry_delay,
)
from src.ingestion.source_health import GapTracker, shutdown_gap_reason

MAX_CONSECUTIVE_FAILURES = 8


def failure_policy(
    error: Exception,
) -> tuple[str, bool, int | None]:
    if isinstance(error, (HelixHTTPError, OAuthHTTPError)):
        status = error.status_code

        if status == 429:
            return (
                "RATE_LIMITED",
                True,
                getattr(error, "rate_limit_reset", None),
            )

        if status in {401, 403}:
            return (
                "AUTHENTICATION_FAILED",
                False,
                None,
            )

        return (
            "API_UNAVAILABLE",
            is_retryable_http_status(status),
            None,
        )

    if isinstance(error, OAuthError):
        return "AUTHENTICATION_FAILED", False, None

    if isinstance(error, HelixError):
        return "API_UNAVAILABLE", True, None

    return "UNKNOWN", False, None


def validate_poll_channels(
    channel_ids: Sequence[str],
    *,
    allow_empty: bool = False,
) -> None:
    if len(channel_ids) > MAX_CHANNELS or (not channel_ids and not allow_empty):
        raise ValueError("Invalid number of channels.")

    if any(not channel_id.isascii() or not channel_id.isdecimal() for channel_id in channel_ids):
        raise ValueError("Invalid channel identifier.")

    if len(set(channel_ids)) != len(channel_ids):
        raise ValueError("Duplicate channel identifiers.")


def run_helix(
    client: HelixClient,
    channel_ids: list[str],
    stop: Event,
    *,
    poll_interval: float = POLL_INTERVAL_SECONDS,
    max_failures: int = MAX_CONSECUTIVE_FAILURES,
    channel_provider: Callable[[], tuple[str, ...]] | None = None,
    category_observer: Callable[[dict[str, str]], None] | None = None,
    previous_gaps: Sequence[Mapping[str, Any]] = (),
) -> Iterator[dict[str, Any]]:
    dynamic = channel_provider is not None

    validate_poll_channels(
        channel_ids,
        allow_empty=dynamic,
    )

    if poll_interval <= 0 or max_failures < 1:
        raise ValueError("Invalid polling configuration.")

    channels = list(channel_ids)

    tracker = GapTracker("HELIX")

    failures = 0
    consecutive_503 = 0

    last_contact: datetime | None = None

    while not stop.is_set():
        if channel_provider is not None:
            channels = list(channel_provider())

            validate_poll_channels(
                channels,
                allow_empty=True,
            )

        if not channels:
            last_contact = None

            closed = tracker.close_gap(datetime.now(UTC))

            if closed is not None:
                yield closed

            if stop.wait(poll_interval):
                break

            continue

        try:
            streams = client.get_streams(channels)

            observed_at = datetime.now(UTC)

            if dynamic:
                snapshots = [
                    (
                        build_stream_snapshot(
                            streams[channel_id],
                            observed_at,
                        )
                        if channel_id in streams
                        else build_offline_snapshot(
                            channel_id,
                            observed_at,
                        )
                    )
                    for channel_id in channels
                ]

            else:
                snapshots = [
                    build_stream_snapshot(
                        stream,
                        observed_at,
                    )
                    for stream in streams.values()
                ]

        except (HelixError, OAuthError) as error:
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

            if getattr(error, "status_code", None) == 503:
                consecutive_503 += 1

            else:
                consecutive_503 = 0

            if not retryable or failures >= max_failures or consecutive_503 >= 2:
                raise

            delay = retry_delay(
                failures - 1,
                rate_limited=reason == "RATE_LIMITED",
                rate_limit_reset=reset,
            )

            if stop.wait(delay):
                break

            continue

        if category_observer is not None:
            categories = {
                stream.category_id: stream.category_name
                for stream in streams.values()
                if stream.category_id and stream.category_name
            }

            if categories:
                category_observer(categories)

        failures = 0
        consecutive_503 = 0

        last_contact = observed_at

        yield from close_previous_gaps(
            previous_gaps,
            "HELIX",
            observed_at,
        )

        previous_gaps = ()

        closed = tracker.close_gap(observed_at)

        if closed is not None:
            yield closed

        yield from snapshots

        if stop.wait(poll_interval):
            break

    if last_contact is not None and not tracker.has_open_gap:
        opened = tracker.open_gap(
            shutdown_gap_reason(stop),
            datetime.now(UTC),
            gap_start=last_contact,
        )

        if opened is not None:
            yield opened
