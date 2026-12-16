from pymongo import MongoClient
from pymongo.errors import PyMongoError

from infrastructure.mongodb.init_serving import (
    ADMIN_SECRET,
    initialize_collections,
    verify_validation,
)
from src.insights.schema import (
    INSIGHTS_INDEXES,
    INSIGHTS_VALIDATORS,
)
from src.serving.schema import DATABASE_NAME


def main() -> int:
    try:
        password = ADMIN_SECRET.read_text(
            encoding="utf-8-sig",
        ).strip()

        if not password:
            raise RuntimeError(
                "Missing administrator credentials.",
            )

        with MongoClient(
            host="127.0.0.1",
            port=27017,
            username="mongo_admin",
            password=password,
            authSource="admin",
            serverSelectionTimeoutMS=5000,
        ) as client:
            client.admin.command("ping")

            database = client[DATABASE_NAME]

            print("MongoDB connection: PASS")

            initialize_collections(
                database,
                INSIGHTS_VALIDATORS,
                INSIGHTS_INDEXES,
            )

            verify_validation(
                database,
                INSIGHTS_VALIDATORS,
            )

        print("MongoDB insights initialization: PASS")

        return 0

    except (OSError, PyMongoError, RuntimeError) as error:
        print(
            f"MongoDB insights initialization: FAIL ({type(error).__name__})",
        )

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
