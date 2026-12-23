from threading import Event
from unittest.mock import Mock

import pytest

from src.ingestion import helix_worker
from src.ingestion.helix import (
    HelixClient,
    HelixError,
    HelixHTTPError,
    LiveStream,
)
from src.ingestion.oauth import OAuthError
from src.ingestion.source_health import GatewayStop

CHANNELS = ["1001", "1002"]


@pytest.fixture
def client() -> Mock:
    return Mock(spec=HelixClient)


@pytest.fixture
def stop(monkeypatch: pytest.MonkeyPatch) -> GatewayStop:
    event = GatewayStop()

    monkeypatch.setattr(
        event,
        "wait",
        Mock(side_effect=lambda delay: event.is_set()),
    )

    return event


@pytest.fixture
def stream() -> LiveStream:
    return LiveStream(
        channel_id="1001",
        stream_id="9001",
        category_id="5001",
        viewer_count=1500,
        started_at="2024-01-01T00:00:00Z",
    )


@pytest.mark.parametrize(
    ("planned", "expected_reason"),
    [(True, "PLANNED_SHUTDOWN"), (False, "UNPLANNED_SHUTDOWN")],
)
def test_successful_poll(
    client: Mock,
    stop: GatewayStop,
    stream: LiveStream,
    planned: bool,
    expected_reason: str,
) -> None:
    client.get_streams.return_value = {"1001": stream}

    events = helix_worker.run_helix(
        client,
        CHANNELS,
        stop,
    )

    snapshot = next(events)

    assert snapshot["event_type"] == "stream.snapshot"
    assert snapshot["channel_id"] == "1001"
    assert snapshot["payload"]["viewer_count"] == 1500
    assert snapshot["payload"]["status"] == "ONLINE"

    client.get_streams.assert_called_once_with(CHANNELS)

    if planned:
        stop.request_planned_shutdown()
    else:
        stop.set()

    shutdown = next(events)

    assert shutdown["payload"]["reason"] == expected_reason

    with pytest.raises(StopIteration):
        next(events)


def test_empty_response_is_not_offline(
    client: Mock,
    stop: Event,
) -> None:
    client.get_streams.return_value = {}

    stop.wait.side_effect = None
    stop.wait.return_value = True

    events = list(helix_worker.run_helix(client, CHANNELS, stop))

    assert len(events) == 1
    assert events[0]["event_type"] == "source.health"
    assert events[0]["payload"]["reason"] == "UNPLANNED_SHUTDOWN"

    stop.wait.assert_called_once_with(30)


def test_recovery_after_failure(
    client: Mock,
    stop: Event,
    stream: LiveStream,
) -> None:
    client.get_streams.side_effect = [
        HelixError("Synthetic network error."),
        {"1001": stream},
    ]

    events = helix_worker.run_helix(
        client,
        CHANNELS,
        stop,
    )

    opened = next(events)
    closed = next(events)
    snapshot = next(events)

    assert opened["payload"]["status"] == "GAP_OPEN"
    assert closed["payload"]["status"] == "GAP_CLOSED"

    assert opened["payload"]["gap_id"] == closed["payload"]["gap_id"]

    assert snapshot["event_type"] == "stream.snapshot"

    assert client.get_streams.call_count == 2

    events.close()


@pytest.mark.parametrize(
    "error",
    [
        HelixHTTPError(401),
        HelixHTTPError(403),
        OAuthError("Synthetic OAuth error."),
    ],
)
def test_authentication_failure(
    client: Mock,
    stop: Event,
    error: Exception,
) -> None:
    client.get_streams.side_effect = error

    events = helix_worker.run_helix(
        client,
        CHANNELS,
        stop,
    )

    opened = next(events)

    assert opened["payload"]["reason"] == "AUTHENTICATION_FAILED"

    with pytest.raises(type(error)):
        next(events)

    stop.wait.assert_not_called()


def test_rate_limit(
    client: Mock,
    stop: Event,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client.get_streams.side_effect = HelixHTTPError(
        429,
        rate_limit_reset=1797350460,
    )

    delay = Mock(return_value=120.0)

    monkeypatch.setattr(
        helix_worker,
        "retry_delay",
        delay,
    )

    stop.wait.side_effect = None
    stop.wait.return_value = True

    events = list(helix_worker.run_helix(client, CHANNELS, stop))

    assert len(events) == 1
    assert events[0]["payload"]["reason"] == "RATE_LIMITED"

    delay.assert_called_once_with(
        0,
        rate_limited=True,
        rate_limit_reset=1797350460,
    )

    stop.wait.assert_called_once_with(120.0)


def test_service_unavailable_retry_once(
    client: Mock,
    stop: Event,
) -> None:
    client.get_streams.side_effect = HelixHTTPError(503)

    events = helix_worker.run_helix(
        client,
        CHANNELS,
        stop,
    )

    opened = next(events)

    assert opened["payload"]["reason"] == "API_UNAVAILABLE"

    with pytest.raises(HelixHTTPError):
        next(events)

    assert client.get_streams.call_count == 2
    stop.wait.assert_called_once()


def test_retry_limit(
    client: Mock,
    stop: Event,
) -> None:
    client.get_streams.side_effect = HelixError("Synthetic failure.")

    events = helix_worker.run_helix(
        client,
        CHANNELS,
        stop,
        max_failures=3,
    )

    assert next(events)["payload"]["status"] == "GAP_OPEN"

    with pytest.raises(HelixError):
        next(events)

    assert client.get_streams.call_count == 3
    assert stop.wait.call_count == 2


def test_stop_before_start(
    client: Mock,
    stop: Event,
) -> None:
    stop.set()

    assert list(helix_worker.run_helix(client, CHANNELS, stop)) == []

    client.get_streams.assert_not_called()


@pytest.mark.parametrize(
    "channels",
    [
        [],
        ["invalid"],
        ["1001", "1001"],
        ["１２３"],
    ],
)
def test_invalid_channels(
    client: Mock,
    stop: Event,
    channels: list[str],
) -> None:
    with pytest.raises(ValueError):
        list(helix_worker.run_helix(client, channels, stop))

    client.get_streams.assert_not_called()


@pytest.mark.parametrize(
    ("interval", "max_failures"),
    [(0, 8), (30, 0)],
)
def test_invalid_polling_configuration(
    client: Mock,
    stop: Event,
    interval: float,
    max_failures: int,
) -> None:
    with pytest.raises(ValueError):
        list(
            helix_worker.run_helix(
                client,
                CHANNELS,
                stop,
                poll_interval=interval,
                max_failures=max_failures,
            )
        )
