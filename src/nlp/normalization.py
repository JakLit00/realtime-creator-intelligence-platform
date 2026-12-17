import unicodedata
from dataclasses import dataclass, field

from src.nlp.emote_resolver import ResolvedMessage
from src.nlp.emote_semantics import EmoteSemantics
from src.nlp.semantic_cache import SemanticCache
from src.nlp.text_cleaning import strip_urls


@dataclass(frozen=True)
class NormalizedMessage:
    text: str = field(repr=False)
    emote_semantics: tuple[EmoteSemantics, ...]
    resolved_emote_count: int
    cache_miss_count: int

    @property
    def usable_emote_count(self) -> int:
        return len(self.emote_semantics)

    @property
    def ignored_emote_count(self) -> int:
        return self.resolved_emote_count - self.usable_emote_count


def normalize_text(text: str) -> str:
    text = unicodedata.normalize("NFC", text)

    cleaned = "".join(" " if unicodedata.category(char) in {"Cc", "Cs"} else char for char in text)

    return " ".join(strip_urls(cleaned).split())


def normalize_message(
    message: ResolvedMessage,
    cache: SemanticCache,
) -> NormalizedMessage:
    text_parts: list[str] = []
    semantics: list[EmoteSemantics] = []

    resolved_count = 0
    cache_miss_count = 0

    for part in message.parts:
        if isinstance(part, str):
            text_parts.append(part)
            continue

        resolved_count += 1
        text_parts.append(" ")

        result = cache.lookup(part)

        if result is None:
            cache_miss_count += 1
            continue

        if result.usable:
            semantics.append(result)

    return NormalizedMessage(
        text=normalize_text("".join(text_parts)),
        emote_semantics=tuple(semantics),
        resolved_emote_count=resolved_count,
        cache_miss_count=cache_miss_count,
    )
