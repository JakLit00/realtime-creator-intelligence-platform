from pathlib import Path
from typing import Any

from bson import ObjectId
from pymongo import MongoClient
from pymongo.database import Database
from pymongo.errors import PyMongoError, WriteError

from src.serving.schema import (
    COLLECTION_INDEXES,
    COLLECTION_VALIDATORS,
    DATABASE_NAME,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

ADMIN_SECRET = PROJECT_ROOT / "secrets" / "mongo_admin.txt"


def initialize_collections(
    database: Database[dict[str, Any]],
    validators: dict[str, Any],
    indexes: dict[str, Any],
) -> None:
    for name, validator in validators.items():
        existing = list(
            database.list_collections(
                filter={"name": name},
            ),
        )

        if not existing:
            database.create_collection(
                name,
                validator=validator,
                validationLevel="strict",
                validationAction="error",
            )

            print(f"CREATED: {name}")

        else:
            options = existing[0]["options"]

            if (
                options.get("validator") != validator
                or options.get("validationLevel", "strict") != "strict"
                or options.get("validationAction", "error") != "error"
            ):
                raise RuntimeError(
                    f"Existing collection schema mismatch: {name}",
                )

            print(f"EXISTS: {name}")

        collection = database[name]

        for index_name, keys, unique in indexes[name]:
            collection.create_index(
                keys,
                name=index_name,
                unique=unique,
            )

            index = collection.index_information()[index_name]

            if index["key"] != keys or index.get("unique", False) != unique:
                raise RuntimeError(
                    f"Index configuration mismatch: {index_name}",
                )

            print(f"PASS: {index_name}")


def verify_validation(
    database: Database[dict[str, Any]],
    validators: dict[str, Any],
) -> None:
    for name in validators:
        collection = database[name]

        probe_id = ObjectId()

        try:
            collection.insert_one({"_id": probe_id})

        except WriteError as error:
            if error.code != 121:
                raise

        else:
            collection.delete_one({"_id": probe_id})

            raise RuntimeError(
                f"Invalid document accepted: {name}",
            )

        print(f"PASS: Schema validation - {name}")

        invalid_documents = collection.count_documents(
            {
                "$nor": [
                    validators[name],
                ],
            },
        )

        if invalid_documents != 0:
            raise RuntimeError(
                f"Invalid existing documents: {name}",
            )

        print(f"PASS: Existing documents - {name}")


def main() -> int:
    try:
        password = ADMIN_SECRET.read_text(
            encoding="utf-8-sig",
        ).strip()

        if not password:
            raise RuntimeError("Missing administrator credentials.")

        with MongoClient(
            host="127.0.0.1",
            port=27017,
            username="mongo_admin",
            password=password,
            authSource="admin",
            serverSelectionTimeoutMS=5000,
        ) as client:
            client.admin.command("ping")

            print("MongoDB connection: PASS")

            database = client[DATABASE_NAME]

            initialize_collections(
                database,
                COLLECTION_VALIDATORS,
                COLLECTION_INDEXES,
            )
            verify_validation(
                database,
                COLLECTION_VALIDATORS,
            )

        print("MongoDB serving initialization: PASS")

        return 0

    except (OSError, PyMongoError, RuntimeError) as error:
        print(
            f"MongoDB serving initialization: FAIL ({type(error).__name__})",
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
