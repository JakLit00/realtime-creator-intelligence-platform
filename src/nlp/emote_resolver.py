import re
from dataclasses import dataclass, field
from typing import Literal

from src.ingestion.chat import ChatFragment, ChatMessage
from src.nlp.emote_registry import EmoteRegistry

TOKEN_PATTERN = re.compile(r"\s+|\S+")


@dataclass(frozen=True)
class ResolvedEmote:
    provider: Literal["TWITCH", "7TV"]
    emote_id: str | None
    alias: str
    canonical_name: str | None = None

    @property
    def cache_key(self) -> str | None:
        if self.emote_id is None:
            return None

        return f"{self.provider}:{self.emote_id}"


type ResolvedPart = str | ResolvedEmote


@dataclass(frozen=True)
class ResolvedMessage:
    parts: tuple[ResolvedPart, ...] = field(repr=False)

    @property
    def emotes(self) -> tuple[ResolvedEmote, ...]:
        return tuple(part for part in self.parts if isinstance(part, ResolvedEmote))


class EmoteResolver:
    def __init__(self, registry: EmoteRegistry) -> None:
        self._registry = registry

    def _resolve_text(
        self,
        channel_id: str,
        text: str,
    ) -> list[ResolvedPart]:
        parts: list[ResolvedPart] = []

        for token in TOKEN_PATTERN.findall(text):
            if token.isspace():
                parts.append(token)
                continue

            emote = self._registry.resolve(channel_id, token)

            if emote is None:
                parts.append(token)
                continue

            parts.append(
                ResolvedEmote(
                    provider="7TV",
                    emote_id=emote.emote_id,
                    alias=emote.alias,
                    canonical_name=emote.canonical_name,
                )
            )

        return parts

    def resolve(self, message: ChatMessage) -> ResolvedMessage:
        fragments = message.fragments or (ChatFragment(kind="text", text=message.text),)

        parts: list[ResolvedPart] = []

        for fragment in fragments:
            if fragment.kind == "text":
                parts.extend(
                    self._resolve_text(
                        message.channel_id,
                        fragment.text,
                    )
                )

            elif fragment.kind == "emote" and fragment.emote_id:
                parts.append(
                    ResolvedEmote(
                        provider="TWITCH",
                        emote_id=fragment.emote_id,
                        alias=fragment.text,
                    )
                )

            else:
                parts.append(" ")

        return ResolvedMessage(parts=tuple(parts))
