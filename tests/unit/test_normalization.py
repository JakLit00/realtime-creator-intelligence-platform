import pytest

from src.nlp.emote_resolver import (
    ResolvedEmote,
    ResolvedMessage,
)
from src.nlp.emote_semantics import (
    UNKNOWN_SEMANTICS,
    EmoteSemantics,
)
from src.nlp.normalization import (
    normalize_message,
    normalize_text,
)
from src.nlp.semantic_cache import SemanticCache

POSITIVE = EmoteSemantics(
    reaction="APPROVAL",
    sentiment="POSITIVE",
    confidence=0.95,
    context_dependent=False,
)

KNOWN = ResolvedEmote("7TV", "known123", "WW")
UNKNOWN = ResolvedEmote("7TV", "unknown123", "Example")
MISSING = ResolvedEmote("7TV", "missing123", "Missing")


@pytest.fixture
def cache() -> SemanticCache:
    return SemanticCache(
        {
            KNOWN.cache_key: POSITIVE,
            UNKNOWN.cache_key: UNKNOWN_SEMANTICS,
        }
    )


@pytest.mark.parametrize(
    ("text", "expected"),
    [
        ("  Fix   your microphone  ", "Fix your microphone"),
        ("Fix\nyour\tmicrophone", "Fix your microphone"),
        ("Fix\x00audio", "Fix audio"),
        ("Cafe\u0301", "Café"),
        ("NOT GOOD!!!", "NOT GOOD!!!"),
        ("Your mic is muted https://example.com", "Your mic is muted"),
        ("https://example.com", ""),
        ("www.example.com discord.gg/test", ""),
        ("", ""),
    ],
)
def test_text_normalization(
    text: str,
    expected: str,
) -> None:
    assert normalize_text(text) == expected


def test_plain_text(cache: SemanticCache) -> None:
    message = ResolvedMessage(parts=("Please fix your audio",))

    result = normalize_message(message, cache)

    assert result.text == "Please fix your audio"
    assert result.usable_emote_count == 0
    assert result.resolved_emote_count == 0


def test_mixed_message(cache: SemanticCache) -> None:
    message = ResolvedMessage(parts=(KNOWN, " Please fix audio ", UNKNOWN))

    result = normalize_message(message, cache)

    assert result.text == "Please fix audio"
    assert result.emote_semantics == (POSITIVE,)
    assert result.resolved_emote_count == 2
    assert result.usable_emote_count == 1
    assert result.ignored_emote_count == 1


def test_repeated_emotes(cache: SemanticCache) -> None:
    message = ResolvedMessage(parts=(KNOWN, " ", KNOWN, " ", KNOWN))

    result = normalize_message(message, cache)

    assert result.text == ""
    assert result.usable_emote_count == 3


def test_unknown_emote(cache: SemanticCache) -> None:
    result = normalize_message(
        ResolvedMessage(parts=(UNKNOWN,)),
        cache,
    )

    assert result.text == ""
    assert result.usable_emote_count == 0
    assert result.ignored_emote_count == 1
    assert result.cache_miss_count == 0


def test_cache_miss(cache: SemanticCache) -> None:
    result = normalize_message(
        ResolvedMessage(parts=(MISSING,)),
        cache,
    )

    assert result.text == ""
    assert result.cache_miss_count == 1
    assert result.ignored_emote_count == 1


def test_emote_does_not_join_words(
    cache: SemanticCache,
) -> None:
    result = normalize_message(
        ResolvedMessage(parts=("Fix", KNOWN, "audio")),
        cache,
    )

    assert result.text == "Fix audio"


def test_native_twitch_cache_miss(
    cache: SemanticCache,
) -> None:
    result = normalize_message(
        ResolvedMessage(parts=(ResolvedEmote("TWITCH", "25", "Kappa"),)),
        cache,
    )

    assert result.cache_miss_count == 1
    assert result.usable_emote_count == 0


def test_text_hidden_from_repr(
    cache: SemanticCache,
) -> None:
    result = normalize_message(
        ResolvedMessage(parts=("Private synthetic text",)),
        cache,
    )

    assert "Private synthetic text" not in repr(result)
