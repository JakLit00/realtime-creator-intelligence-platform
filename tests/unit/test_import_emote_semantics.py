from pathlib import Path

import pytest

from src.nlp.import_emote_semantics import (
    collection_validator,
    load_documents,
)


def test_empty_import_rejected(
    tmp_path: Path,
) -> None:
    path = tmp_path / "empty.jsonl"
    path.write_text("", encoding="utf-8")

    with pytest.raises((ValueError, RuntimeError)):
        load_documents(path)


def test_invalid_json_rejected(
    tmp_path: Path,
) -> None:
    path = tmp_path / "invalid.jsonl"
    path.write_text("{invalid", encoding="utf-8")

    with pytest.raises((ValueError, RuntimeError)):
        load_documents(path)


def test_collection_validator() -> None:
    schema = collection_validator()["$jsonSchema"]

    assert schema["bsonType"] == "object"
    assert schema["additionalProperties"] is False

    assert {
        "_id",
        "schema_version",
        "provider",
        "emote_id",
        "semantics",
        "processing_status",
    }.issubset(schema["required"])
