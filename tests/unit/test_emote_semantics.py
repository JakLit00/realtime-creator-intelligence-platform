import json
from typing import Any

import pytest

from src.nlp.emote_semantics import (
    UNKNOWN_SEMANTICS,
    parse_semantics,
)


@pytest.fixture
def payload() -> dict[str, Any]:
    return {
        "reaction": "APPROVAL",
        "sentiment": "POSITIVE",
        "confidence": 0.95,
        "context_dependent": False,
    }


def test_valid_semantics(
    payload: dict[str, Any],
) -> None:
    result = parse_semantics(json.dumps(payload))

    assert result.usable
    assert result.reaction == "APPROVAL"
    assert result.sentiment == "POSITIVE"


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("reaction", "INVALID"),
        ("reaction", "UNKNOWN"),
        ("sentiment", "INVALID"),
        ("sentiment", "UNKNOWN"),
        ("sentiment", "AMBIGUOUS"),
        ("confidence", 0.84),
        ("confidence", -0.1),
        ("confidence", 1.1),
        ("confidence", float("nan")),
        ("confidence", float("inf")),
        ("confidence", "0.95"),
        ("confidence", True),
        ("context_dependent", True),
        ("context_dependent", "false"),
    ],
)
def test_unusable_semantics(
    payload: dict[str, Any],
    field: str,
    value: object,
) -> None:
    payload[field] = value

    result = parse_semantics(json.dumps(payload))

    assert result == UNKNOWN_SEMANTICS
    assert not result.usable


@pytest.mark.parametrize(
    "raw",
    [
        "",
        "Invalid JSON",
        "null",
        "[]",
        "{}",
        "a" * 4097,
    ],
)
def test_invalid_response(raw: str) -> None:
    assert parse_semantics(raw) == UNKNOWN_SEMANTICS


def test_additional_properties_rejected(
    payload: dict[str, Any],
) -> None:
    payload["instructions"] = "Untrusted content"

    assert parse_semantics(json.dumps(payload)) == UNKNOWN_SEMANTICS


def test_confidence_boundary(
    payload: dict[str, Any],
) -> None:
    payload["confidence"] = 0.85

    assert parse_semantics(json.dumps(payload)).usable
