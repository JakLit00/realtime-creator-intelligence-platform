from dataclasses import dataclass
from datetime import UTC, datetime
from threading import Event, RLock
from typing import Any
from uuid import uuid4

from src.common.validation import validate_event


class GatewayStop(Event):
    """One-shot stop signal that preserves the reason for the first request."""

    def __init__(self) -> None:
        super().__init__()
        self.reason: str | None = None
        self._request_lock = RLock()

    def _request(self, reason: str) -> None:
        with self._request_lock:
            if self.reason is None:
                self.reason = reason
                super().set()

    def set(self) -> None:
        self._request("UNPLANNED_SHUTDOWN")

    def request_planned_shutdown(self) -> None:
        self._request("PLANNED_SHUTDOWN")


def shutdown_gap_reason(stop: Event) -> str:
    if isinstance(stop, GatewayStop) and stop.reason is not None:
        return stop.reason

    return "UNPLANNED_SHUTDOWN"


@dataclass(frozen=True)
class SourceGap:
    gap_id: str
    reason: str
    started_at: datetime


def utc_timestamp(value: datetime) -> str:
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("Timezone-aware datetime required.")

    return value.astimezone(UTC).isoformat().replace("+00:00", "Z")


class GapTracker:
    def __init__(
        self,
        transport: str,
        source: str = "twitch",
    ) -> None:
        if transport not in {"EVENTSUB", "HELIX", "SYNTHETIC"}:
            raise ValueError("Unsupported source transport.")

        if source not in {"twitch", "synthetic"}:
            raise ValueError("Unsupported source.")

        self._transport = transport
        self._source = source
        self._source_session_id = uuid4().hex
        self._active_gap: SourceGap | None = None

    @property
    def has_open_gap(self) -> bool:
        return self._active_gap is not None

    def _build_event(
        self,
        gap: SourceGap,
        observed_at: datetime,
        *,
        closed: bool,
    ) -> dict[str, Any]:
        timestamp = utc_timestamp(observed_at)

        event = {
            "schema_version": 1,
            "event_id": uuid4().hex,
            "event_type": "source.health",
            "event_time": timestamp,
            "ingested_at": timestamp,
            "source": self._source,
            "channel_id": None,
            "stream_id": None,
            "payload": {
                "gap_id": gap.gap_id,
                "source_session_id": self._source_session_id,
                "transport": self._transport,
                "status": "GAP_CLOSED" if closed else "GAP_OPEN",
                "reason": gap.reason,
                "gap_start": utc_timestamp(gap.started_at),
                "gap_end": timestamp if closed else None,
            },
        }

        validate_event(
            event,
            expected_event_type="source.health",
        )

        return event

    def open_gap(
        self,
        reason: str,
        observed_at: datetime,
        *,
        gap_start: datetime | None = None,
    ) -> dict[str, Any] | None:
        if self._active_gap is not None:
            return None

        started_at = gap_start if gap_start is not None else observed_at

        gap = SourceGap(
            gap_id=uuid4().hex,
            reason=reason,
            started_at=started_at,
        )

        event = self._build_event(
            gap,
            observed_at,
            closed=False,
        )

        self._active_gap = gap

        return event

    def close_gap(
        self,
        observed_at: datetime,
    ) -> dict[str, Any] | None:
        if self._active_gap is None:
            return None

        event = self._build_event(
            self._active_gap,
            observed_at,
            closed=True,
        )

        self._active_gap = None

        return event
