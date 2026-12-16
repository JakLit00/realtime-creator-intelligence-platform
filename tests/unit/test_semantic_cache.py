from dataclasses import asdict
from unittest.mock import Mock

import pytest

from src.nlp.emote_resolver import ResolvedEmote
from src.nlp.emote_semantics import UNKNOWN_SEMANTICS
from src.nlp.semantic_cache import (
    PROJECTION,
    SemanticCacheError,
    load_semantic_cache,
)


@pytest.fixture
def document() -> dict:
    return {
        "_id": "7TV:emote123",
        "schema_version": 1,
        "provider": "7TV",
        "emote_id": "emote123",
        "processing_status": "CLASSIFIED",
        "semantics": {
            "reaction": "APPROVAL",
            "sentiment": "POSITIVE",
            "confidence": 0.95,
            "context_dependent": False,
        },
    }


@pytest.fixture
def collection(document: dict) -> Mock:
    collection = Mock()
    collection.find.return_value = [document]
    return collection


def test_cache_lookup(collection: Mock) -> None:
    cache = load_semantic_cache(
        collection,
        expected_count=1,
    )

    emote = ResolvedEmote("7TV", "emote123", "WW")

    result = cache.lookup(emote)

    assert result is not None
    assert result.usable
    assert result.sentiment == "POSITIVE"
    assert len(cache) == 1
    assert cache.usable_count == 1


def test_cache_miss(collection: Mock) -> None:
    cache = load_semantic_cache(
        collection,
        expected_count=1,
    )

    assert cache.lookup(ResolvedEmote("7TV", "missing", "WW")) is None


def test_provider_isolation(collection: Mock) -> None:
    cache = load_semantic_cache(
        collection,
        expected_count=1,
    )

    assert cache.lookup(ResolvedEmote("TWITCH", "emote123", "WW")) is None


def test_no_database_queries_during_lookup(
    collection: Mock,
) -> None:
    cache = load_semantic_cache(
        collection,
        expected_count=1,
    )

    emote = ResolvedEmote("7TV", "emote123", "WW")

    for _ in range(1000):
        cache.lookup(emote)

    collection.find.assert_called_once_with(
        {},
        PROJECTION,
    )


def test_sarcasm_not_used(
    collection: Mock,
    document: dict,
) -> None:
    document["semantics"]["reaction"] = "SARCASM"

    cache = load_semantic_cache(
        collection,
        expected_count=1,
    )

    assert cache.lookup(ResolvedEmote("7TV", "emote123", "WW")) == UNKNOWN_SEMANTICS

    assert cache.usable_count == 0


@pytest.mark.parametrize(
    "status",
    ["UNKNOWN", "DOWNLOAD_ERROR", "DECODE_ERROR"],
)
def test_unknown_semantics(
    collection: Mock,
    document: dict,
    status: str,
) -> None:
    document["processing_status"] = status
    document["semantics"] = asdict(UNKNOWN_SEMANTICS)

    cache = load_semantic_cache(
        collection,
        expected_count=1,
    )

    assert cache.lookup(ResolvedEmote("7TV", "emote123", "WW")) == UNKNOWN_SEMANTICS


def test_incomplete_cache(collection: Mock) -> None:
    with pytest.raises(SemanticCacheError):
        load_semantic_cache(
            collection,
            expected_count=2,
        )


def test_duplicate_id(
    collection: Mock,
    document: dict,
) -> None:
    collection.find.return_value = [
        document,
        document,
    ]

    with pytest.raises(SemanticCacheError):
        load_semantic_cache(
            collection,
            expected_count=2,
        )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("_id", "invalid"),
        ("provider", "UNKNOWN"),
        ("schema_version", 2),
        ("processing_status", "INVALID"),
        ("semantics", {}),
    ],
)
def test_invalid_document(
    collection: Mock,
    document: dict,
    field: str,
    value: object,
) -> None:
    document[field] = value

    with pytest.raises(SemanticCacheError):
        load_semantic_cache(
            collection,
            expected_count=1,
        )


def test_database_failure(collection: Mock) -> None:
    collection.find.side_effect = RuntimeError()

    with pytest.raises(RuntimeError):
        load_semantic_cache(
            collection,
            expected_count=1,
        )
