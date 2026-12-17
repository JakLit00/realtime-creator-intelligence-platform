from typing import Any

from pymongo import MongoClient
from pymongo.database import Database
from pymongo.errors import PyMongoError

from infrastructure.mongodb.init_serving import ADMIN_SECRET, verify_validation
from src.serving.schema import (
    CHAT_COLLECTION,
    CHAT_FIELDS,
    COLLECTION_VALIDATORS,
    DATABASE_NAME,
    build_validator,
)


def migrate(database: Database[dict[str, Any]]) -> None:
    collection = database[CHAT_COLLECTION]

    legacy_validator = build_validator(CHAT_FIELDS)
    target_validator = COLLECTION_VALIDATORS[CHAT_COLLECTION]

    options = collection.options()

    current_validator = options.get("validator")

    if (
        options.get("validationLevel", "strict") != "strict"
        or options.get("validationAction", "error") != "error"
    ):
        raise RuntimeError("Unexpected validation configuration.")

    if current_validator not in (
        legacy_validator,
        target_validator,
    ):
        raise RuntimeError("Unexpected existing chat schema.")

    documents_before = collection.count_documents({})

    invalid_documents = collection.count_documents(
        {"$nor": [target_validator]},
    )

    if invalid_documents:
        raise RuntimeError("Existing documents violate target schema.")

    print("Existing document compatibility: PASS")

    if current_validator == legacy_validator:
        database.command(
            "collMod",
            CHAT_COLLECTION,
            validator=target_validator,
            validationLevel="strict",
            validationAction="error",
        )

        print("Chat schema migrated: PASS")

    else:
        print("Chat schema already migrated: PASS")

    if collection.options().get("validator") != target_validator:
        raise RuntimeError("Target validator mismatch.")

    verify_validation(
        database,
        {CHAT_COLLECTION: target_validator},
    )

    if collection.count_documents({}) != documents_before:
        raise RuntimeError("Document count changed during migration.")

    print("Document preservation: PASS")
    print("Preserved documents:", documents_before)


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

            migrate(client[DATABASE_NAME])

        print("Chat farewell migration: PASS")

        return 0

    except (OSError, PyMongoError, RuntimeError) as error:
        print(
            f"Chat farewell migration: FAIL ({type(error).__name__})",
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
