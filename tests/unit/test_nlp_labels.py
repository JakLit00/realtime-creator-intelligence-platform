import json
from pathlib import Path

from src.nlp.labels import (
    INTENT_LABELS,
    TECHNICAL_TOPIC_LABELS,
    UNCLASSIFIED,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]


def load_payload_properties() -> dict:
    path = PROJECT_ROOT / "contracts/chat_signal.v1.json"

    schema = json.loads(path.read_text(encoding="utf-8"))

    return schema["properties"]["payload"]["properties"]


def test_intent_labels_match_contract() -> None:
    properties = load_payload_properties()

    expected = set(properties["intent"]["enum"])

    assert set(INTENT_LABELS) | {UNCLASSIFIED} == expected
    assert UNCLASSIFIED not in INTENT_LABELS


def test_topic_labels_match_contract() -> None:
    properties = load_payload_properties()

    expected = set(properties["topic"]["enum"])

    assert set(TECHNICAL_TOPIC_LABELS) | {None} == expected
