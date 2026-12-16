import json
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from src.nlp.labels import (
    INTENT_LABELS,
    TECHNICAL_TOPIC_LABELS,
)
from src.nlp.normalization import normalize_text

PROJECT_ROOT = Path(__file__).resolve().parents[2]

DATASET_PATH = PROJECT_ROOT / "datasets" / "nlp" / "intent_examples.v1.jsonl"

EXPECTED_SPLITS = {
    "train": 60,
    "validation": 20,
    "test": 20,
}

EXPECTED_TOPIC_SPLITS = {
    "train": 15,
    "validation": 5,
    "test": 5,
}

REQUIRED_FIELDS = {
    "example_id",
    "split",
    "text",
    "intent",
    "topic",
    "source",
    "dataset_version",
}


@dataclass(frozen=True)
class TrainingExample:
    example_id: str
    split: str
    text: str
    intent: str
    topic: str | None


def load_dataset(
    path: Path = DATASET_PATH,
) -> list[TrainingExample]:
    examples: list[TrainingExample] = []

    ids: set[str] = set()
    texts: set[str] = set()

    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue

        record = json.loads(line)

        if not isinstance(record, dict) or set(record) != REQUIRED_FIELDS:
            raise ValueError("Invalid training record structure.")

        if (
            type(record["dataset_version"]) is not int
            or record["dataset_version"] != 1
            or record["source"] != "synthetic"
            or record["split"] not in EXPECTED_SPLITS
            or record["intent"] not in INTENT_LABELS
        ):
            raise ValueError("Invalid training record.")

        example_id = record["example_id"]

        if (
            not isinstance(example_id, str)
            or not example_id.strip()
            or not isinstance(record["text"], str)
        ):
            raise ValueError("Invalid training example.")

        text = normalize_text(record["text"])
        intent = record["intent"]
        topic = record["topic"]

        if not text:
            raise ValueError("Empty training example.")

        if example_id in ids or text.casefold() in texts:
            raise ValueError("Duplicate training example.")

        if intent == "TECHNICAL_ISSUE":
            if topic not in TECHNICAL_TOPIC_LABELS:
                raise ValueError("Invalid technical topic.")
        elif topic is not None:
            raise ValueError("Unexpected technical topic.")

        ids.add(example_id)
        texts.add(text.casefold())

        examples.append(
            TrainingExample(
                example_id=example_id,
                split=record["split"],
                text=text,
                intent=intent,
                topic=topic,
            )
        )

    intent_counts = Counter((example.split, example.intent) for example in examples)

    expected_intents = {
        (split, intent): count
        for split, count in EXPECTED_SPLITS.items()
        for intent in INTENT_LABELS
    }

    if intent_counts != expected_intents:
        raise ValueError("Unexpected intent distribution.")

    topic_counts = Counter(
        (example.split, example.topic)
        for example in examples
        if example.intent == "TECHNICAL_ISSUE"
    )

    expected_topics = {
        (split, topic): count
        for split, count in EXPECTED_TOPIC_SPLITS.items()
        for topic in TECHNICAL_TOPIC_LABELS
    }

    if topic_counts != expected_topics:
        raise ValueError("Unexpected topic distribution.")

    return examples
