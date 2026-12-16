from pathlib import Path
from typing import Any

from pymongo import MongoClient
from pymongo.database import Database

from src.serving.schema import (
    COLLECTION_INDEXES,
    COLLECTION_VALIDATORS,
    DATABASE_NAME,
)

MONGODB_HOST = "mongodb"
MONGODB_PORT = 27017

WRITER_SECRET = Path("/run/secrets/mongo_writer")


class ServingInitializationError(RuntimeError):
    pass


def create_writer_client() -> MongoClient[dict[str, Any]]:
    password = WRITER_SECRET.read_text(
        encoding="utf-8-sig",
    ).strip()

    if not password:
        raise ServingInitializationError(
            "Missing MongoDB writer credentials.",
        )

    return MongoClient(
        host=MONGODB_HOST,
        port=MONGODB_PORT,
        username="pipeline_writer",
        password=password,
        authSource=DATABASE_NAME,
        serverSelectionTimeoutMS=5000,
        retryWrites=False,
        tz_aware=True,
    )


def verify_serving_collections(
    database: Database[dict[str, Any]],
) -> None:
    existing_collections = set(
        database.list_collection_names(),
    )

    for name, validator in COLLECTION_VALIDATORS.items():
        if name not in existing_collections:
            raise ServingInitializationError(
                f"Missing serving collection: {name}",
            )

        collection = database[name]

        options = collection.options()

        if (
            options.get("validator") != validator
            or options.get("validationLevel", "strict") != "strict"
            or options.get("validationAction", "error") != "error"
        ):
            raise ServingInitializationError(
                f"Invalid collection schema: {name}",
            )

        indexes = collection.index_information()

        for index_name, keys, unique in COLLECTION_INDEXES[name]:
            index = indexes.get(index_name)

            if index is None or index["key"] != keys or index.get("unique", False) != unique:
                raise ServingInitializationError(
                    f"Invalid serving index: {index_name}",
                )

        print(f"PASS: Serving collection - {name}")
