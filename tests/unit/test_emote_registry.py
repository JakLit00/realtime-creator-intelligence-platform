from unittest.mock import Mock

import pytest

from src.nlp.emote_registry import EmoteRegistry, RefreshResult
from src.nlp.seventv import (
    SevenTVClient,
    SevenTVEmote,
    SevenTVError,
    SevenTVHTTPError,
)

GLOBAL = SevenTVEmote("global01", "WW", "Win")
LOCAL = SevenTVEmote("channel01", "WW", "Happy")
OTHER = SevenTVEmote("channel02", "LL", "Sad")


@pytest.fixture
def client() -> Mock:
    client = Mock(spec=SevenTVClient)
    client.get_global_emotes.return_value = {"WW": GLOBAL}
    client.get_channel_emotes.side_effect = lambda channel_id: (
        {"WW": LOCAL} if channel_id == "1001" else {}
    )
    return client


@pytest.fixture
def clock() -> Mock:
    return Mock(return_value=100.0)


@pytest.fixture
def registry(
    client: Mock,
    clock: Mock,
) -> EmoteRegistry:
    return EmoteRegistry(
        client,
        ("1001", "1002"),
        clock=clock,
    )


def test_initial_cache_empty(
    registry: EmoteRegistry,
    client: Mock,
) -> None:
    assert registry.resolve("1001", "WW") is None
    client.get_global_emotes.assert_not_called()
    client.get_channel_emotes.assert_not_called()


def test_initial_refresh(
    registry: EmoteRegistry,
) -> None:
    assert registry.refresh_due() == RefreshResult(3, 3, 0)


def test_channel_alias_priority(
    registry: EmoteRegistry,
) -> None:
    registry.refresh_due()

    assert registry.resolve("1001", "WW") == LOCAL
    assert registry.resolve("1002", "WW") == GLOBAL


def test_case_sensitive_resolution(
    registry: EmoteRegistry,
) -> None:
    registry.refresh_due()

    assert registry.resolve("1001", "ww") is None
    assert registry.resolve("1001", "UNKNOWN") is None
    assert registry.resolve("9999", "WW") is None


def test_refresh_not_due(
    registry: EmoteRegistry,
    clock: Mock,
    client: Mock,
) -> None:
    registry.refresh_due()

    clock.return_value = 399.0

    assert registry.refresh_due() == RefreshResult(0, 0, 0)
    assert client.get_global_emotes.call_count == 1
    assert client.get_channel_emotes.call_count == 2


def test_expired_cache_replaced(
    registry: EmoteRegistry,
    clock: Mock,
    client: Mock,
) -> None:
    registry.refresh_due()

    clock.return_value = 400.0

    client.get_channel_emotes.side_effect = None
    client.get_channel_emotes.return_value = {"LL": OTHER}

    assert registry.refresh_due() == RefreshResult(3, 3, 0)
    assert registry.resolve("1001", "WW") == GLOBAL
    assert registry.resolve("1001", "LL") == OTHER


def test_failed_refresh_preserves_cache(
    registry: EmoteRegistry,
    clock: Mock,
    client: Mock,
) -> None:
    registry.refresh_due()

    clock.return_value = 400.0

    client.get_global_emotes.side_effect = SevenTVError()
    client.get_channel_emotes.side_effect = SevenTVError()

    assert registry.refresh_due() == RefreshResult(3, 0, 3)

    assert registry.resolve("1001", "WW") == LOCAL
    assert registry.resolve("1002", "WW") == GLOBAL


def test_failed_initial_channel_lookup(
    registry: EmoteRegistry,
    client: Mock,
) -> None:
    client.get_channel_emotes.side_effect = SevenTVError()

    assert registry.refresh_due() == RefreshResult(3, 1, 2)

    assert registry.resolve("1001", "WW") is None


def test_failed_refresh_retry_interval(
    registry: EmoteRegistry,
    clock: Mock,
    client: Mock,
) -> None:
    client.get_global_emotes.side_effect = SevenTVError()

    assert registry.refresh_due() == RefreshResult(3, 2, 1)

    clock.return_value = 159.0

    assert registry.refresh_due() == RefreshResult(0, 0, 0)

    clock.return_value = 160.0

    client.get_global_emotes.side_effect = None

    assert registry.refresh_due() == RefreshResult(1, 1, 0)


def test_rate_limit_pauses_requests(
    registry: EmoteRegistry,
    clock: Mock,
    client: Mock,
) -> None:
    client.get_global_emotes.side_effect = SevenTVHTTPError(429)

    assert registry.refresh_due() == RefreshResult(1, 0, 1)

    client.get_channel_emotes.assert_not_called()

    clock.return_value = 159.0

    assert registry.refresh_due() == RefreshResult(0, 0, 0)

    clock.return_value = 160.0

    client.get_global_emotes.side_effect = None

    assert registry.refresh_due() == RefreshResult(3, 3, 0)
