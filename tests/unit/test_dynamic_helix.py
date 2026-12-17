from datetime import UTC, datetime
from threading import Event
from unittest.mock import Mock, call

import pytest

from src.ingestion.events import build_offline_snapshot
from src.ingestion.helix import (
    HelixClient,
    HelixHTTPError,
    LiveStream,
)
from src.ingestion.helix_worker import run_helix

NOW = datetime(
    2026,
    12,
    17,
    12,
    0,
    tzinfo=UTC,
)


def make_stream(
    channel_id: str,
    viewers: int = 1000,
) -> LiveStream:
    return LiveStream(
        channel_id=channel_id,
        stream_id=f"stream-{channel_id}",
        category_id="100",
        viewer_count=viewers,
        started_at="2026-12-17T10:00:00Z",
    )


@pytest.fixture
def client() -> Mock:
    return Mock(spec=HelixClient)


@pytest.fixture
def stop() -> Mock:
    stop = Mock(spec=Event)

    stop.is_set.return_value = False
    stop.wait.return_value = True

    return stop


def test_offline_snapshot_contract() -> None:
    event = build_offline_snapshot(
        "1",
        NOW,
    )

    assert event["channel_id"] == "1"
    assert event["stream_id"] is None

    assert event["payload"] == {
        "status": "OFFLINE",
        "category_id": None,
        "viewer_count": None,
        "started_at": None,
    }


def test_online_and_offline_snapshots(
    client: Mock,
    stop: Mock,
) -> None:
    client.get_streams.return_value = {
        "1": make_stream("1", 1500),
    }

    events = list(
        run_helix(
            client,
            [],
            stop,
            channel_provider=lambda: ("1", "2"),
        )
    )

    snapshots = [event for event in events if event["event_type"] == "stream.snapshot"]

    assert len(snapshots) == 2

    assert snapshots[0]["payload"]["status"] == "ONLINE"

    assert snapshots[0]["payload"]["viewer_count"] == 1500

    assert snapshots[1]["payload"]["status"] == "OFFLINE"

    assert snapshots[1]["payload"]["viewer_count"] is None


def test_dynamic_channel_rotation(
    client: Mock,
    stop: Mock,
) -> None:
    provider = Mock(
        side_effect=[
            ("1", "2"),
            ("2", "3"),
        ],
    )

    client.get_streams.side_effect = [
        {
            "1": make_stream("1"),
            "2": make_stream("2"),
        },
        {
            "2": make_stream("2"),
            "3": make_stream("3"),
        },
    ]

    stop.wait.side_effect = [
        False,
        True,
    ]

    events = list(
        run_helix(
            client,
            [],
            stop,
            channel_provider=provider,
        )
    )

    assert client.get_streams.call_args_list == [
        call(["1", "2"]),
        call(["2", "3"]),
    ]

    snapshots = [event for event in events if event["event_type"] == "stream.snapshot"]

    assert [event["channel_id"] for event in snapshots] == [
        "1",
        "2",
        "2",
        "3",
    ]


def test_no_channels_no_request(
    client: Mock,
    stop: Mock,
) -> None:
    events = list(
        run_helix(
            client,
            [],
            stop,
            channel_provider=lambda: (),
        )
    )

    assert events == []

    client.get_streams.assert_not_called()


def test_api_failure_not_offline(
    client: Mock,
    stop: Mock,
) -> None:
    client.get_streams.side_effect = HelixHTTPError(503)

    events = list(
        run_helix(
            client,
            [],
            stop,
            channel_provider=lambda: ("1", "2"),
        )
    )

    assert len(events) == 1

    assert events[0]["event_type"] == "source.health"

    assert events[0]["payload"]["reason"] == "API_UNAVAILABLE"


def test_all_creators_offline(
    client: Mock,
    stop: Mock,
) -> None:
    client.get_streams.return_value = {}

    events = list(
        run_helix(
            client,
            [],
            stop,
            channel_provider=lambda: ("1", "2"),
        )
    )

    snapshots = [event for event in events if event["event_type"] == "stream.snapshot"]

    assert len(snapshots) == 2

    assert all(event["payload"]["status"] == "OFFLINE" for event in snapshots)

    assert all(event["payload"]["viewer_count"] is None for event in snapshots)


def test_invalid_dynamic_channels(
    client: Mock,
    stop: Mock,
) -> None:
    with pytest.raises(ValueError):
        list(
            run_helix(
                client,
                [],
                stop,
                channel_provider=lambda: (
                    "1",
                    "1",
                ),
            )
        )

    client.get_streams.assert_not_called()


def test_category_observation(
    client: Mock,
    stop: Mock,
) -> None:
    client.get_streams.return_value = {
        "1": LiveStream(
            channel_id="1",
            stream_id="stream-1",
            category_id="100",
            category_name="Just Chatting",
            viewer_count=1000,
            started_at="2026-12-17T10:00:00Z",
        ),
    }

    observer = Mock()

    list(
        run_helix(
            client,
            [],
            stop,
            channel_provider=lambda: ("1", "2"),
            category_observer=observer,
        )
    )

    observer.assert_called_once_with({"100": "Just Chatting"})


def test_failed_poll_does_not_update_catalog(
    client: Mock,
    stop: Mock,
) -> None:
    client.get_streams.side_effect = HelixHTTPError(503)

    observer = Mock()

    list(
        run_helix(
            client,
            [],
            stop,
            channel_provider=lambda: ("1",),
            category_observer=observer,
        )
    )

    observer.assert_not_called()
