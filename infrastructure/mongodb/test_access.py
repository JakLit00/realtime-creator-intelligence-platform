from collections.abc import Callable
from pathlib import Path
from typing import Any
from uuid import uuid4

from pymongo import MongoClient
from pymongo.errors import OperationFailure

DATABASE = "creator_intelligence"
SECRETS_DIR = Path("/run/secrets")


def create_client(
    username: str,
    secret: str,
    auth_db: str,
) -> MongoClient[dict[str, Any]]:
    password = (SECRETS_DIR / secret).read_text(encoding="ascii").strip()

    return MongoClient(
        host="mongodb",
        port=27017,
        username=username,
        password=password,
        authSource=auth_db,
        serverSelectionTimeoutMS=5000,
    )


def check(label: str, operation: Callable[[], bool]) -> None:
    try:
        if not operation():
            raise AssertionError(label)
    except Exception:
        print(f"FAIL: {label}")
        raise

    print(f"PASS: {label}")


def is_denied(operation: Callable[[], object]) -> bool:
    try:
        operation()
    except OperationFailure as error:
        if error.code == 13:
            return True
        raise

    return False


def main() -> None:
    collection_name = f"_access_test_{uuid4().hex}"

    with (
        create_client("mongo_admin", "mongo_admin.txt", "admin") as admin,
        create_client("pipeline_writer", "mongo_writer.txt", DATABASE) as writer,
        create_client("dashboard_reader", "mongo_reader.txt", DATABASE) as reader,
        MongoClient("mongodb", 27017, serverSelectionTimeoutMS=5000) as anonymous,
    ):
        check(
            "Administrator authentication",
            lambda: admin.admin.command("usersInfo", {"forAllDBs": True})["ok"] == 1,
        )

        writer_db = writer[DATABASE]
        writer_collection = writer_db[collection_name]
        reader_collection = reader[DATABASE][collection_name]

        try:
            check(
                "Writer insert",
                lambda: writer_collection.insert_one({"_id": "test", "value": 1}).acknowledged,
            )

            check(
                "Writer update",
                lambda: (
                    writer_collection.update_one(
                        {"_id": "test"},
                        {"$set": {"value": 2}},
                    ).modified_count
                    == 1
                ),
            )

            check(
                "Writer read",
                lambda: writer_collection.find_one({"_id": "test"}) == {"_id": "test", "value": 2},
            )

            check(
                "Reader read",
                lambda: reader_collection.find_one({"_id": "test"}) == {"_id": "test", "value": 2},
            )

            check(
                "Reader write denied",
                lambda: is_denied(lambda: reader_collection.insert_one({"_id": "forbidden"})),
            )

            check(
                "Reader delete denied",
                lambda: is_denied(lambda: reader_collection.delete_one({"_id": "test"})),
            )

            check(
                "Writer cross-database read denied",
                lambda: is_denied(lambda: writer.admin["system.users"].find_one({})),
            )

            check(
                "Anonymous read denied",
                lambda: is_denied(lambda: anonymous[DATABASE][collection_name].find_one({})),
            )

            check(
                "Writer delete",
                lambda: writer_collection.delete_one({"_id": "test"}).deleted_count == 1,
            )

        finally:
            check(
                "Test collection cleanup",
                lambda: writer_db.drop_collection(collection_name)["ok"] == 1,
            )


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Error type: {type(error).__name__}")
        print(f"Error code: {getattr(error, 'code', None)}")
        raise SystemExit(1) from None

    print("MongoDB access control tests: PASS")
