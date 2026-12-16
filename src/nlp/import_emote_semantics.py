import json
from dataclasses import asdict
from pathlib import Path
from typing import Any

from pymongo import MongoClient, ReplaceOne

from src.nlp.emote_semantics import (
    UNKNOWN_SEMANTICS,
    get_validator,
    load_semantics_schema,
    parse_semantics,
)
from src.nlp.seventv import valid_identifier

DATABASE = "creator_intelligence"
COLLECTION = "emote_semantics"
BATCH_SIZE = 500

INPUT_FILE = Path("/app/artifacts/emote_enrichment/emote_semantics.jsonl")

ALLOWED_STATUSES = [
    "CLASSIFIED",
    "UNKNOWN",
    "DOWNLOAD_ERROR",
    "DECODE_ERROR",
]


def load_documents(path: Path) -> list[dict[str, Any]]:
    documents = {}

    for line in path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue

        record = json.loads(line)

        if (
            type(record["schema_version"]) is not int
            or record["schema_version"] != 1
            or record["provider"] != "7TV"
            or not valid_identifier(record["emote_id"])
            or type(record["animated"]) is not bool
        ):
            raise ValueError("Invalid emote record.")

        status = record["processing_status"]

        if status not in ALLOWED_STATUSES:
            raise ValueError("Invalid processing status.")

        semantics = record["semantics"]

        get_validator().validate(semantics)

        parsed = parse_semantics(json.dumps(semantics))

        if status == "CLASSIFIED":
            if not parsed.usable:
                raise ValueError("Unusable classification.")
        elif semantics != asdict(UNKNOWN_SEMANTICS):
            raise ValueError("Invalid unknown classification.")

        document_id = f"7TV:{record['emote_id']}"

        if document_id in documents:
            raise ValueError("Duplicate emote identifier.")

        documents[document_id] = {
            "_id": document_id,
            "schema_version": 1,
            "provider": "7TV",
            "emote_id": record["emote_id"],
            "canonical_name": record["canonical_name"],
            "animated": record["animated"],
            "semantics": asdict(parsed),
            "model": record["model"],
            "classified_at": record["classified_at"],
            "processing_status": status,
        }

    if len(documents) != 5895:
        raise ValueError("Unexpected dataset size.")

    return list(documents.values())


def collection_validator() -> dict[str, Any]:
    schema = load_semantics_schema()

    semantics_schema = {
        key: schema[key]
        for key in (
            "type",
            "required",
            "properties",
            "additionalProperties",
        )
    }

    properties = {
        "_id": {"bsonType": "string"},
        "schema_version": {"enum": [1]},
        "provider": {"enum": ["7TV"]},
        "emote_id": {"bsonType": "string"},
        "canonical_name": {"bsonType": ["string", "null"]},
        "animated": {"bsonType": "bool"},
        "semantics": semantics_schema,
        "model": {"bsonType": ["string", "null"]},
        "classified_at": {"bsonType": "string"},
        "processing_status": {"enum": ALLOWED_STATUSES},
    }

    return {
        "$jsonSchema": {
            "bsonType": "object",
            "required": list(properties),
            "additionalProperties": False,
            "properties": properties,
        }
    }


def main() -> None:
    documents = load_documents(INPUT_FILE)

    password = Path("/run/secrets/mongo_writer.txt").read_text(encoding="ascii").strip()

    with MongoClient(
        host="mongodb",
        port=27017,
        username="pipeline_writer",
        password=password,
        authSource=DATABASE,
        serverSelectionTimeoutMS=5000,
    ) as client:
        database = client[DATABASE]

        validator = collection_validator()

        if COLLECTION not in database.list_collection_names():
            database.create_collection(
                COLLECTION,
                validator=validator,
                validationLevel="strict",
                validationAction="error",
            )

        collection = database[COLLECTION]

        if collection.options().get("validator") != validator:
            raise RuntimeError("Unexpected collection validator.")

        expected = {document["_id"]: document for document in documents}

        existing_ids = {document["_id"] for document in collection.find({}, {"_id": 1})}

        if existing_ids - set(expected):
            raise RuntimeError("Unexpected existing documents.")

        upserted = 0
        matched = 0
        modified = 0

        for offset in range(0, len(documents), BATCH_SIZE):
            batch = documents[offset : offset + BATCH_SIZE]

            result = collection.bulk_write(
                [
                    ReplaceOne(
                        {"_id": document["_id"]},
                        document,
                        upsert=True,
                    )
                    for document in batch
                ],
                ordered=True,
            )

            upserted += result.upserted_count
            matched += result.matched_count
            modified += result.modified_count

        actual = {document["_id"]: document for document in collection.find({})}

        if actual != expected:
            raise RuntimeError("Dataset reconciliation failed.")

        print("Upserted:", upserted)
        print("Matched:", matched)
        print("Modified:", modified)
        print("Total documents:", len(actual))
        print("Classified:", collection.count_documents({"processing_status": "CLASSIFIED"}))
        print("Dataset reconciliation: PASS")
        print("MongoDB import: PASS")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print("Import failed:", type(error).__name__)
        raise SystemExit(1) from None
