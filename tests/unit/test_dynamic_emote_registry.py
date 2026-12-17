from threading import Event
from unittest.mock import Mock, call

import pytest

from src.nlp import runtime
from src.nlp.emote_registry import (
    EmoteRegistry,
    RefreshResult,
)
from src.nlp.semantic_cache import SemanticCache
from src.nlp.seventv import (
    SevenTVClient,
    SevenTVEmote,
)

GLOBAL = SevenTVEmote(
    "global-id",
    "WW",
    "Win",
)

LOCAL = SevenTVEmote(
    "local-id",
    "WW",
    "Happy",
)


@pytest.fixture
def client() -> Mock:
    client = Mock(spec=SevenTVClient)

    client.get_global_emotes.return_value = {
        "WW": GLOBAL,
    }

    client.get_channel_emotes.return_value = {
        "WW": LOCAL,
    }

    return client


@pytest.fixture
def clock() -> Mock:
    return Mock(return_value=100.0)


def test_global_only_initialization(
    client: Mock,
    clock: Mock,
) -> None:
    registry = EmoteRegistry(
        client,
        (),
        clock=clock,
    )

    assert registry.refresh_due() == RefreshResult(
        1,
        1,
        0,
    )

    client.get_global_emotes.assert_called_once()
    client.get_channel_emotes.assert_not_called()


def test_new_channel_refresh(
    client: Mock,
    clock: Mock,
) -> None:
    registry = EmoteRegistry(
        client,
        ("1",),
        clock=clock,
    )

    registry.refresh_due()

    registry.update_channels(("1", "2"))

    assert registry.refresh_due() == RefreshResult(
        1,
        1,
        0,
    )

    assert registry.resolve("2", "WW") == LOCAL

    client.get_global_emotes.assert_called_once()

    assert client.get_channel_emotes.call_args_list == [
        call("1"),
        call("2"),
    ]


def test_removed_channel_not_refreshed(
    client: Mock,
    clock: Mock,
) -> None:
    registry = EmoteRegistry(
        client,
        ("1", "2"),
        clock=clock,
    )

    registry.refresh_due()

    registry.update_channels(("2",))

    clock.return_value = 400.0

    registry.refresh_due()

    assert client.get_channel_emotes.call_args_list == [
        call("1"),
        call("2"),
        call("2"),
    ]

    assert registry.resolve("1", "WW") == LOCAL


def test_returning_channel_refresh(
    client: Mock,
    clock: Mock,
) -> None:
    registry = EmoteRegistry(
        client,
        ("1",),
        clock=clock,
    )

    registry.refresh_due()

    registry.update_channels(())
    registry.update_channels(("1",))

    assert registry.refresh_due() == RefreshResult(
        1,
        1,
        0,
    )

    assert client.get_channel_emotes.call_count == 2


def test_inactive_channel_cache_is_bounded(
    client: Mock,
    clock: Mock,
) -> None:
    registry = EmoteRegistry(
        client,
        (),
        clock=clock,
    )

    for identifier in range(1, 13):
        registry.update_channels((str(identifier),))

        registry.refresh_due()

    assert registry.resolve("1", "WW") is None
    assert registry.resolve("2", "WW") == LOCAL
    assert registry.resolve("12", "WW") == LOCAL

    client.get_global_emotes.assert_called_once()


def test_duplicate_channel_update(
    client: Mock,
    clock: Mock,
) -> None:
    registry = EmoteRegistry(
        client,
        ("1",),
        clock=clock,
    )

    with pytest.raises(ValueError):
        registry.update_channels(("1", "1"))


def test_dynamic_refresh_worker() -> None:
    registry = Mock()

    registry.refresh_due.return_value = RefreshResult(
        1,
        1,
        0,
    )

    stop = Mock(spec=Event)

    stop.wait.side_effect = [
        False,
        True,
    ]

    provider = Mock(return_value=("1", "2"))

    runtime.refresh_registry(
        registry,
        stop,
        channel_provider=provider,
    )

    assert registry.method_calls == [
        call.update_channels(("1", "2")),
        call.refresh_due(),
    ]

    provider.assert_called_once()


def test_partial_runtime_initialization(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    cache = SemanticCache({})

    registry = Mock()

    registry.refresh_due.return_value = RefreshResult(
        1,
        0,
        1,
    )

    monkeypatch.setattr(
        runtime,
        "load_runtime_cache",
        Mock(return_value=cache),
    )

    monkeypatch.setattr(
        runtime,
        "load_encoder",
        Mock(),
    )

    monkeypatch.setattr(
        runtime,
        "load_classifier",
        Mock(),
    )

    monkeypatch.setattr(
        runtime,
        "EmoteRegistry",
        Mock(return_value=registry),
    )

    result = runtime.initialize_nlp(
        (),
        allow_partial_emotes=True,
    )

    assert result.cache is cache
    assert result.registry is registry

    registry.refresh_due.assert_called_once()
