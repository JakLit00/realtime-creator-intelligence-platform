import json
from typing import Any

from pymongo.collection import Collection

from src.nlp.emote_resolver import ResolvedEmote
from src.nlp.emote_semantics import (
    UNKNOWN_SEMANTICS,
    EmoteSemantics,
    get_validator,
    parse_semantics,
)
from src.nlp.seventv import valid_identifier

EXPECTED_DOCUMENTS = 5895

PROJECTION = {
    "_id": 1,
    "schema_version": 1,
    "provider": 1,
    "emote_id": 1,
    "semantics": 1,
    "processing_status": 1,
}

ALLOWED_STATUSES = {
    "CLASSIFIED",
    "UNKNOWN",
    "DOWNLOAD_ERROR",
    "DECODE_ERROR",
}


class SemanticCacheError(RuntimeError):
    pass


class SemanticCache:
    def __init__(
        self,
        entries: dict[str, EmoteSemantics],
    ) -> None:
        self._entries = dict(entries)

    def __len__(self) -> int:
        return len(self._entries)

    @property
    def usable_count(self) -> int:
        return sum(semantics.usable for semantics in self._entries.values())

    def lookup(
        self,
        emote: ResolvedEmote,
    ) -> EmoteSemantics | None:
        key = emote.cache_key

        if key is None:
            return None

        return self._entries.get(key)


def load_semantic_cache(
    collection: Collection[dict[str, Any]],
    expected_count: int = EXPECTED_DOCUMENTS,
) -> SemanticCache:
    entries: dict[str, EmoteSemantics] = {}

    validator = get_validator()

    for document in collection.find({}, PROJECTION):
        emote_id = document.get("emote_id")
        key = document.get("_id")

        if (
            type(document.get("schema_version")) is not int
            or document["schema_version"] != 1
            or document.get("provider") != "7TV"
            or not valid_identifier(emote_id)
            or key != f"7TV:{emote_id}"
            or key in entries
        ):
            raise SemanticCacheError("Invalid semantic cache identity.")

        status = document.get("processing_status")

        if status not in ALLOWED_STATUSES:
            raise SemanticCacheError("Invalid processing status.")

        raw = document.get("semantics")

        if not validator.is_valid(raw):
            raise SemanticCacheError("Invalid semantic document.")

        parsed = parse_semantics(json.dumps(raw))

        if status == "CLASSIFIED":
            if not parsed.usable:
                raise SemanticCacheError("Unusable classified document.")

            if parsed.reaction == "SARCASM":
                parsed = UNKNOWN_SEMANTICS

        else:
            if parsed != UNKNOWN_SEMANTICS:
                raise SemanticCacheError("Invalid unknown document.")

        entries[key] = parsed

    if len(entries) != expected_count:
        raise SemanticCacheError("Incomplete semantic cache.")

    return SemanticCache(entries)
