from unittest.mock import Mock

from src.ingestion.chat import ChatMessage
from src.nlp.emote_registry import EmoteRegistry
from src.nlp.emote_resolver import EmoteResolver, ResolvedEmote
from src.nlp.normalization import normalize_message
from src.nlp.semantic_cache import SemanticCache
from src.nlp.seventv import parse_emote_set


def test_identical_alias_and_id() -> None:
    result = parse_emote_set(
        {
            "emotes": [
                {"id": "emote1", "name": "WW"},
                {"id": "emote1", "name": "WW"},
            ]
        }
    )

    assert len(result) == 1
    assert result["WW"].emote_id == "emote1"


def test_ambiguous_alias_is_order_independent() -> None:
    records = [
        {"id": "emote1", "name": "WW"},
        {"id": "emote2", "name": "WW"},
        {"id": "emote3", "name": "WW"},
    ]

    first = parse_emote_set({"emotes": records})
    second = parse_emote_set({"emotes": list(reversed(records))})

    assert first == second
    assert first["WW"].emote_id is None


def test_ambiguous_alias_blocks_global_fallback() -> None:
    client = Mock()

    client.get_global_emotes.return_value = parse_emote_set(
        {
            "emotes": [
                {"id": "global1", "name": "WW"},
            ]
        }
    )

    client.get_channel_emotes.return_value = parse_emote_set(
        {
            "emotes": [
                {"id": "emote1", "name": "WW"},
                {"id": "emote2", "name": "WW"},
            ]
        }
    )

    registry = EmoteRegistry(client, ("1001",))

    refresh = registry.refresh_due()

    assert refresh.failed == 0

    result = registry.resolve("1001", "WW")

    assert result is not None
    assert result.emote_id is None

    resolver = EmoteResolver(registry)

    message = ChatMessage(
        event_id="synthetic-1",
        channel_id="1001",
        event_time="2026-12-16T00:00:00Z",
        text="WW",
    )

    resolved = resolver.resolve(message)

    assert len(resolved.emotes) == 1
    assert resolved.emotes[0].emote_id is None

    normalized = normalize_message(
        resolved,
        SemanticCache({}),
    )

    assert normalized.text == ""
    assert normalized.resolved_emote_count == 1
    assert normalized.usable_emote_count == 0
    assert normalized.cache_miss_count == 1


def test_ambiguous_emote_has_no_cache_key() -> None:
    emote = ResolvedEmote(
        provider="7TV",
        emote_id=None,
        alias="WW",
    )

    assert emote.cache_key is None
    assert SemanticCache({}).lookup(emote) is None
