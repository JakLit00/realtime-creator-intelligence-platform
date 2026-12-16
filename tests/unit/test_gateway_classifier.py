from unittest.mock import Mock

from src.ingestion.chat import ChatMessage
from src.ingestion.events import Classification
from src.nlp.emote_resolver import (
    ResolvedEmote,
    ResolvedMessage,
)
from src.nlp.emote_semantics import EmoteSemantics
from src.nlp.gateway_classifier import GatewayClassifier
from src.nlp.semantic_cache import SemanticCache


def test_gateway_classifier_batch() -> None:
    emote = ResolvedEmote(
        "7TV",
        "emote123",
        "Example",
    )

    semantics = EmoteSemantics(
        reaction="APPROVAL",
        sentiment="POSITIVE",
        confidence=0.95,
        context_dependent=False,
    )

    cache = SemanticCache({emote.cache_key: semantics})

    resolver = Mock()

    resolver.resolve.side_effect = [
        ResolvedMessage(parts=("What game?", " ", emote)),
        ResolvedMessage(parts=(emote,)),
    ]

    expected = [
        Classification(
            intent="QUESTION",
            topic=None,
            confidence=0.75,
            model_version="test-v1",
        ),
        Classification(
            intent="REACTION",
            topic=None,
            confidence=0.95,
            model_version="test-v1",
        ),
    ]

    classifier = Mock()
    classifier.classify_batch.return_value = expected

    adapter = GatewayClassifier(
        resolver,
        cache,
        classifier,
    )

    messages = [
        ChatMessage(
            event_id=str(index),
            channel_id="1001",
            event_time="2026-12-16T00:00:00Z",
            text=text,
        )
        for index, text in enumerate(["What game? Example", "Example"])
    ]

    assert adapter(messages) == expected

    classifier.classify_batch.assert_called_once()

    normalized = classifier.classify_batch.call_args.args[0]

    assert normalized[0].text == "What game?"
    assert normalized[0].emote_semantics == (semantics,)

    assert normalized[1].text == ""
    assert normalized[1].usable_emote_count == 1

    assert [call.args[0] for call in resolver.resolve.call_args_list] == messages


def test_empty_batch() -> None:
    resolver = Mock()
    classifier = Mock()
    classifier.classify_batch.return_value = []

    adapter = GatewayClassifier(
        resolver,
        SemanticCache({}),
        classifier,
    )

    assert adapter([]) == []

    resolver.resolve.assert_not_called()
    classifier.classify_batch.assert_called_once_with([])
