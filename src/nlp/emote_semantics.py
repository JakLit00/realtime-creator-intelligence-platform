import json
from dataclasses import dataclass
from functools import lru_cache
from pathlib import Path
from typing import Any

from jsonschema import Draft202012Validator

PROJECT_ROOT = Path(__file__).resolve().parents[2]

SCHEMA_PATH = PROJECT_ROOT / "contracts" / "emote_semantics.v1.json"

MIN_CONFIDENCE = 0.85
MAX_RESPONSE_LENGTH = 4096


@dataclass(frozen=True)
class EmoteSemantics:
    reaction: str
    sentiment: str
    confidence: float
    context_dependent: bool

    @property
    def usable(self) -> bool:
        return (
            self.reaction != "UNKNOWN"
            and self.sentiment
            not in {
                "UNKNOWN",
                "AMBIGUOUS",
            }
            and not self.context_dependent
            and self.confidence >= MIN_CONFIDENCE
        )


UNKNOWN_SEMANTICS = EmoteSemantics(
    reaction="UNKNOWN",
    sentiment="UNKNOWN",
    confidence=0.0,
    context_dependent=True,
)


@lru_cache(maxsize=1)
def load_semantics_schema() -> dict[str, Any]:
    schema = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))

    Draft202012Validator.check_schema(schema)

    return schema


@lru_cache(maxsize=1)
def get_validator() -> Draft202012Validator:
    return Draft202012Validator(load_semantics_schema())


def parse_semantics(
    raw: str,
) -> EmoteSemantics:
    if not isinstance(raw, str) or len(raw) > MAX_RESPONSE_LENGTH:
        return UNKNOWN_SEMANTICS

    try:
        payload = json.loads(raw)

        json.dumps(
            payload,
            allow_nan=False,
        )

    except (ValueError, RecursionError):
        return UNKNOWN_SEMANTICS

    if not get_validator().is_valid(payload):
        return UNKNOWN_SEMANTICS

    result = EmoteSemantics(
        reaction=payload["reaction"],
        sentiment=payload["sentiment"],
        confidence=float(payload["confidence"]),
        context_dependent=payload["context_dependent"],
    )

    if not result.usable:
        return UNKNOWN_SEMANTICS

    return result
