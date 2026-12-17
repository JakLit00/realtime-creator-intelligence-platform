from datetime import UTC, datetime, timedelta
from threading import Event
from unittest.mock import Mock, patch

import pytest

from src.ingestion.creator_controller import (
    CreatorController,
    run_discovery,
)
from src.ingestion.creator_selection import LiveCandidate
from src.ingestion.discovery import DiscoveryClient
from src.ingestion.helix import (
    HelixError,
    HelixHTTPError,
)

NOW = datetime(
    2026,
    12,
    17,
    12,
    0,
    tzinfo=UTC,
)


def candidate(
    identifier: int,
    category: str = "Counter-Strike 2",
) -> LiveCandidate:
    return LiveCandidate(
        channel_id=str(identifier),
        user_login=f"creator_{identifier}",
        stream_id=f"stream_{identifier}",
        category_id="100",
        category_name=category,
        viewer_count=1000,
        language="en",
    )


@pytest.fixture
def client() -> Mock:
    client = Mock(spec=DiscoveryClient)

    client.get_preferred_categories.return_value = {
        "just chatting": "100",
        "irl": "200",
    }

    client.get_active_creators.return_value = ()

    client.discover.return_value = (
        candidate(1, "Just Chatting"),
        candidate(2, "IRL"),
    )

    return client


@pytest.fixture
def clock() -> Mock:
    return Mock(return_value=NOW)


@pytest.fixture
def controller(
    client: Mock,
    clock: Mock,
) -> CreatorController:
    return CreatorController(
        client,
        clock=clock,
    )


def test_initial_snapshot(
    controller: CreatorController,
) -> None:
    assert controller.snapshot() is None


def test_first_refresh(
    controller: CreatorController,
) -> None:
    snapshot = controller.refresh()

    assert snapshot.revision == 1
    assert snapshot.observed_at == NOW

    assert snapshot.plan.channel_ids == (
        "1",
        "2",
    )

    assert snapshot.plan.added == (
        "1",
        "2",
    )

    assert snapshot.plan.live_count == 2

    assert controller.snapshot() is snapshot


def test_categories_are_cached(
    controller: CreatorController,
    client: Mock,
) -> None:
    first = controller.refresh()

    client.get_active_creators.return_value = tuple(
        tracked.candidate for tracked in first.plan.tracked
    )

    second = controller.refresh()

    assert second.revision == 2

    client.get_preferred_categories.assert_called_once()

    assert client.discover.call_count == 2


def test_offline_transition(
    controller: CreatorController,
    client: Mock,
    clock: Mock,
) -> None:
    controller.refresh()

    client.get_active_creators.return_value = (candidate(2, "IRL"),)

    clock.return_value = NOW + timedelta(seconds=60)

    snapshot = controller.refresh()

    assert snapshot.plan.offline_started == ("1",)
    assert snapshot.plan.grace_count == 1
    assert snapshot.plan.live_count == 1
    assert snapshot.plan.removed == ()


def test_resume_during_grace_period(
    controller: CreatorController,
    client: Mock,
    clock: Mock,
) -> None:
    controller.refresh()

    client.get_active_creators.return_value = (candidate(2, "IRL"),)

    clock.return_value = NOW + timedelta(seconds=60)

    controller.refresh()

    client.get_active_creators.return_value = (
        candidate(1, "Just Chatting"),
        candidate(2, "IRL"),
    )

    clock.return_value = NOW + timedelta(seconds=180)

    snapshot = controller.refresh()

    assert snapshot.plan.resumed == ("1",)
    assert snapshot.plan.grace_count == 0
    assert snapshot.plan.live_count == 2


def test_active_lookup_failure_preserves_snapshot(
    controller: CreatorController,
    client: Mock,
) -> None:
    previous = controller.refresh()

    client.get_active_creators.side_effect = HelixError("Controlled API failure.")

    with pytest.raises(HelixError):
        controller.refresh()

    assert controller.snapshot() is previous

    assert previous.plan.live_count == 2


def test_discovery_failure_preserves_snapshot(
    controller: CreatorController,
    client: Mock,
) -> None:
    previous = controller.refresh()

    client.get_active_creators.return_value = ()

    client.discover.side_effect = HelixHTTPError(
        429,
    )

    with pytest.raises(HelixHTTPError):
        controller.refresh()

    assert controller.snapshot() is previous

    assert previous.plan.grace_count == 0


def test_worker_stops_after_refresh(
    controller: CreatorController,
) -> None:
    stop = Mock(spec=Event)

    stop.is_set.return_value = False
    stop.wait.return_value = True

    run_discovery(
        controller,
        stop,
    )

    snapshot = controller.snapshot()

    assert snapshot is not None
    assert snapshot.revision == 1

    stop.wait.assert_called_once_with(60)


def test_worker_recovers_after_api_failure(
    controller: CreatorController,
    client: Mock,
) -> None:
    stop = Mock(spec=Event)

    stop.is_set.return_value = False
    stop.wait.side_effect = [False, True]

    client.discover.side_effect = [
        HelixError("Controlled API failure."),
        (candidate(1),),
    ]

    with patch(
        "src.ingestion.creator_controller.retry_delay",
        return_value=2,
    ):
        run_discovery(
            controller,
            stop,
        )

    snapshot = controller.snapshot()

    assert snapshot is not None
    assert snapshot.revision == 1
    assert snapshot.plan.live_count == 1

    assert client.discover.call_count == 2


def test_worker_stops_on_authentication_failure(
    controller: CreatorController,
    client: Mock,
) -> None:
    client.discover.side_effect = HelixHTTPError(
        403,
    )

    with pytest.raises(HelixHTTPError):
        run_discovery(
            controller,
            Event(),
        )

    assert controller.snapshot() is None


def test_consecutive_service_failures_are_bounded(
    controller: CreatorController,
    client: Mock,
) -> None:
    stop = Mock(spec=Event)

    stop.is_set.return_value = False
    stop.wait.return_value = False

    client.discover.side_effect = HelixHTTPError(
        503,
    )

    with (
        patch(
            "src.ingestion.creator_controller.retry_delay",
            return_value=1,
        ),
        pytest.raises(HelixHTTPError),
    ):
        run_discovery(
            controller,
            stop,
        )

    assert client.discover.call_count == 2
    assert controller.snapshot() is None
