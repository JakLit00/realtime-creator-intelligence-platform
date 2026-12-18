from datetime import UTC, datetime, timedelta

import pytest

from src.common.validation import EventValidationError
from src.ingestion.gap_recovery import close_previous_gaps
from src.ingestion.source_health import GapTracker

START = datetime(2026, 12, 15, 17, 0, tzinfo=UTC)
DETECTED = START + timedelta(seconds=32)
RECOVERED = START + timedelta(seconds=60)


def test_gap_lifecycle() -> None:
    tracker = GapTracker("EVENTSUB")

    opened = tracker.open_gap(
        "KEEPALIVE_TIMEOUT",
        DETECTED,
        gap_start=START,
    )

    assert opened is not None
    assert tracker.has_open_gap

    assert opened["event_type"] == "source.health"
    assert opened["source"] == "twitch"
    assert opened["channel_id"] is None
    assert opened["stream_id"] is None

    payload = opened["payload"]

    assert payload["transport"] == "EVENTSUB"
    assert payload["status"] == "GAP_OPEN"
    assert payload["gap_start"] == "2026-12-15T17:00:00Z"
    assert payload["gap_end"] is None

    closed = tracker.close_gap(RECOVERED)

    assert closed is not None
    assert not tracker.has_open_gap

    assert closed["event_id"] != opened["event_id"]
    assert closed["payload"]["gap_id"] == payload["gap_id"]
    assert closed["payload"]["source_session_id"] == (payload["source_session_id"])
    assert closed["payload"]["status"] == "GAP_CLOSED"
    assert closed["payload"]["reason"] == "KEEPALIVE_TIMEOUT"
    assert closed["payload"]["gap_start"] == payload["gap_start"]
    assert closed["payload"]["gap_end"] == ("2026-12-15T17:01:00Z")


def test_repeated_failure_does_not_open_new_gap() -> None:
    tracker = GapTracker("EVENTSUB")

    first = tracker.open_gap("CONNECTION_LOST", START)
    second = tracker.open_gap("API_UNAVAILABLE", DETECTED)

    assert first is not None
    assert second is None

    closed = tracker.close_gap(RECOVERED)

    assert closed is not None
    assert closed["payload"]["reason"] == "CONNECTION_LOST"


def test_close_without_open_gap() -> None:
    tracker = GapTracker("HELIX")

    assert tracker.close_gap(START) is None
    assert not tracker.has_open_gap


def test_separate_gaps_have_unique_ids() -> None:
    tracker = GapTracker("HELIX")

    first = tracker.open_gap("API_UNAVAILABLE", START)
    tracker.close_gap(DETECTED)

    second = tracker.open_gap("RATE_LIMITED", RECOVERED)

    assert first is not None
    assert second is not None

    assert first["payload"]["gap_id"] != (second["payload"]["gap_id"])


def test_independent_source_trackers() -> None:
    eventsub = GapTracker("EVENTSUB")
    helix = GapTracker("HELIX")

    eventsub.open_gap("CONNECTION_LOST", START)

    assert eventsub.has_open_gap
    assert not helix.has_open_gap


def test_synthetic_source() -> None:
    tracker = GapTracker(
        transport="SYNTHETIC",
        source="synthetic",
    )

    event = tracker.open_gap("UNKNOWN", START)

    assert event is not None
    assert event["source"] == "synthetic"
    assert event["payload"]["transport"] == "SYNTHETIC"


@pytest.mark.parametrize(
    ("transport", "source"),
    [
        ("UNKNOWN", "twitch"),
        ("HELIX", "unknown"),
    ],
)
def test_invalid_configuration(
    transport: str,
    source: str,
) -> None:
    with pytest.raises(ValueError):
        GapTracker(transport, source)


def test_invalid_reason_does_not_change_state() -> None:
    tracker = GapTracker("HELIX")

    with pytest.raises(EventValidationError):
        tracker.open_gap("INVALID_REASON", START)

    assert not tracker.has_open_gap


def test_naive_timestamp_rejected() -> None:
    tracker = GapTracker("HELIX")

    with pytest.raises(ValueError):
        tracker.open_gap(
            "API_UNAVAILABLE",
            START.replace(tzinfo=None),
        )

    assert not tracker.has_open_gap


def test_future_gap_start_rejected() -> None:
    tracker = GapTracker("HELIX")

    with pytest.raises(EventValidationError):
        tracker.open_gap(
            "API_UNAVAILABLE",
            START,
            gap_start=RECOVERED,
        )

    assert not tracker.has_open_gap


def test_invalid_recovery_preserves_open_gap() -> None:
    tracker = GapTracker("HELIX")

    tracker.open_gap("API_UNAVAILABLE", DETECTED)

    with pytest.raises(EventValidationError):
        tracker.close_gap(START)

    assert tracker.has_open_gap


def test_previous_session_gap_recovery() -> None:
    gaps = [
        {
            "source": "twitch",
            "gap_id": "previous-gap",
            "source_session_id": "previous-session",
            "transport": "EVENTSUB",
            "reason": "PLANNED_SHUTDOWN",
            "gap_start": START,
        }
    ]

    resumed_at = START + timedelta(days=3)

    events = list(
        close_previous_gaps(
            gaps,
            "EVENTSUB",
            resumed_at,
        )
    )

    assert len(events) == 1

    payload = events[0]["payload"]

    assert payload["gap_id"] == "previous-gap"
    assert payload["source_session_id"] == "previous-session"
    assert payload["status"] == "GAP_CLOSED"
    assert payload["reason"] == "PLANNED_SHUTDOWN"
    assert payload["gap_end"] == "2026-12-18T17:00:00Z"

    assert list(close_previous_gaps(gaps, "HELIX", resumed_at)) == []
