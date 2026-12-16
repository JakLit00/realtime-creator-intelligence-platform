import json
from collections import Counter
from pathlib import Path

import pytest

from src.nlp.dataset import DATASET_PATH, load_dataset
from src.nlp.labels import (
    INTENT_LABELS,
    TECHNICAL_TOPIC_LABELS,
)


def test_dataset_size() -> None:
    assert len(load_dataset()) == 700


def test_split_distribution() -> None:
    counts = Counter(example.split for example in load_dataset())

    assert counts == {
        "train": 420,
        "validation": 140,
        "test": 140,
    }


@pytest.mark.parametrize("intent", INTENT_LABELS)
def test_intent_distribution(intent: str) -> None:
    counts = Counter(example.intent for example in load_dataset())

    assert counts[intent] == 100


@pytest.mark.parametrize("topic", TECHNICAL_TOPIC_LABELS)
def test_topic_distribution(topic: str) -> None:
    counts = Counter(example.topic for example in load_dataset())

    assert counts[topic] == 25


def test_unique_examples() -> None:
    examples = load_dataset()

    assert len({example.example_id for example in examples}) == len(examples)

    assert len({example.text.casefold() for example in examples}) == len(examples)


def test_no_topic_for_non_technical_messages() -> None:
    assert all(
        example.topic is None for example in load_dataset() if example.intent != "TECHNICAL_ISSUE"
    )


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("intent", "UNCLASSIFIED"),
        ("split", "invalid"),
        ("source", "twitch"),
        ("dataset_version", 2),
        ("text", ""),
        ("topic", "AUDIO"),
    ],
)
def test_invalid_record(
    tmp_path: Path,
    field: str,
    value: object,
) -> None:
    record = {
        "example_id": "test-001",
        "split": "train",
        "text": "What game is this?",
        "intent": "QUESTION",
        "topic": None,
        "source": "synthetic",
        "dataset_version": 1,
    }

    record[field] = value

    path = tmp_path / "invalid.jsonl"
    path.write_text(
        json.dumps(record),
        encoding="utf-8",
    )

    with pytest.raises(ValueError):
        load_dataset(path)


def test_duplicate_record(tmp_path: Path) -> None:
    line = DATASET_PATH.read_text(encoding="utf-8").splitlines()[0]

    path = tmp_path / "duplicate.jsonl"

    path.write_text(
        f"{line}\n{line}\n",
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="Duplicate"):
        load_dataset(path)


def test_incomplete_dataset(tmp_path: Path) -> None:
    lines = DATASET_PATH.read_text(encoding="utf-8").splitlines()

    path = tmp_path / "incomplete.jsonl"

    path.write_text(
        "\n".join(lines[:-1]),
        encoding="utf-8",
    )

    with pytest.raises(ValueError, match="distribution"):
        load_dataset(path)
