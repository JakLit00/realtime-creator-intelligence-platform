from unittest.mock import Mock

import pytest

from src.ingestion.chat import ChatFragment, ChatMessage
from src.nlp.emote_registry import EmoteRegistry
from src.nlp.emote_resolver import EmoteResolver, ResolvedEmote
from src.nlp.seventv import SevenTVEmote

SEVENTV = SevenTVEmote("emote123", "WW", "Happy")


@pytest.fixture
def registry() -> Mock:
    registry = Mock(spec=EmoteRegistry)

    registry.resolve.side_effect = lambda channel_id, alias: (
        SEVENTV if channel_id == "1001" and alias == "WW" else None
    )

    return registry


@pytest.fixture
def resolver(registry: Mock) -> EmoteResolver:
    return EmoteResolver(registry)


def message(
    text: str,
    fragments: tuple[ChatFragment, ...] = (),
    channel_id: str = "1001",
) -> ChatMessage:
    return ChatMessage(
        event_id="a" * 64,
        channel_id=channel_id,
        event_time="2026-12-15T17:00:00Z",
        text=text,
        fragments=fragments,
    )


def test_seventv_resolution(resolver: EmoteResolver) -> None:
    result = resolver.resolve(message("WW"))

    assert result.emotes == (ResolvedEmote("7TV", "emote123", "WW", "Happy"),)


def test_native_emote_priority(
    resolver: EmoteResolver,
    registry: Mock,
) -> None:
    result = resolver.resolve(
        message(
            "WW",
            (ChatFragment("emote", "WW", "25"),),
        )
    )

    assert result.emotes == (ResolvedEmote("TWITCH", "25", "WW"),)

    registry.resolve.assert_not_called()


def test_channel_aware_resolution(
    resolver: EmoteResolver,
) -> None:
    result = resolver.resolve(message("WW", channel_id="1002"))

    assert result.emotes == ()
    assert result.parts == ("WW",)


def test_repeated_emotes(
    resolver: EmoteResolver,
) -> None:
    result = resolver.resolve(message("WW WW WW"))

    assert len(result.emotes) == 3
    assert len({emote.cache_key for emote in result.emotes}) == 1


def test_preserve_text(
    resolver: EmoteResolver,
) -> None:
    text = "Napraw mikrofon!"

    result = resolver.resolve(message(text))

    assert result.emotes == ()
    assert "".join(result.parts) == text


@pytest.mark.parametrize(
    "text",
    ["ww", "WWW", "WW!", "prefixWW", "unknownEmote"],
)
def test_no_partial_matches(
    resolver: EmoteResolver,
    text: str,
) -> None:
    result = resolver.resolve(message(text))

    assert result.emotes == ()
    assert result.parts == (text,)


def test_opaque_fragment_ignored(
    resolver: EmoteResolver,
    registry: Mock,
) -> None:
    result = resolver.resolve(
        message(
            "private-text",
            (ChatFragment("opaque"),),
        )
    )

    assert result.parts == (" ",)
    assert result.emotes == ()

    registry.resolve.assert_not_called()


def test_provider_cache_keys() -> None:
    twitch = ResolvedEmote("TWITCH", "123", "WW")
    seventv = ResolvedEmote("7TV", "123", "WW")

    assert twitch.cache_key == "TWITCH:123"
    assert seventv.cache_key == "7TV:123"
    assert twitch.cache_key != seventv.cache_key


def test_mixed_message(resolver: EmoteResolver) -> None:
    result = resolver.resolve(
        message(
            "WW Kappa Napraw mikrofon",
            (
                ChatFragment("text", "WW "),
                ChatFragment("emote", "Kappa", "25"),
                ChatFragment("text", " Napraw mikrofon"),
            ),
        )
    )

    assert len(result.emotes) == 2

    assert result.emotes[0].provider == "7TV"
    assert result.emotes[1].provider == "TWITCH"

    remaining = "".join(part for part in result.parts if isinstance(part, str))

    assert remaining.strip() == "Napraw mikrofon"
