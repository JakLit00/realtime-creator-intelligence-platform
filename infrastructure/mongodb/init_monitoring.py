from pathlib import Path

from pymongo import MongoClient
from pymongo.errors import OperationFailure, PyMongoError

from infrastructure.mongodb.init_serving import ADMIN_SECRET
from src.serving.schema import CHAT_COLLECTION, DATABASE_NAME

PROJECT_ROOT = Path(__file__).resolve().parents[2]

MONITOR_SECRET = PROJECT_ROOT / "secrets" / "mongo_monitor.txt"

MONITOR_USERNAME = "monitoring_reader"

MONITOR_ROLES = [
    {
        "role": "clusterMonitor",
        "db": "admin",
    },
    {
        "role": "read",
        "db": "local",
    },
]


def main() -> int:
    try:
        admin_password = ADMIN_SECRET.read_text(
            encoding="utf-8-sig",
        ).strip()

        monitor_password = MONITOR_SECRET.read_text(
            encoding="utf-8-sig",
        ).strip()

        if not admin_password or not monitor_password:
            raise RuntimeError("Missing MongoDB credentials.")

        with MongoClient(
            host="127.0.0.1",
            port=27017,
            username="mongo_admin",
            password=admin_password,
            authSource="admin",
            serverSelectionTimeoutMS=5000,
        ) as admin:
            admin.admin.command("ping")

            result = admin.admin.command(
                "usersInfo",
                MONITOR_USERNAME,
            )

            users = result["users"]

            if not users:
                admin.admin.command(
                    "createUser",
                    MONITOR_USERNAME,
                    pwd=monitor_password,
                    roles=MONITOR_ROLES,
                )

                print("Monitoring user created.")

            else:
                actual = {(role["role"], role["db"]) for role in users[0]["roles"]}

                expected = {(role["role"], role["db"]) for role in MONITOR_ROLES}

                if actual != expected:
                    raise RuntimeError("Unexpected monitoring permissions.")

                print("Monitoring user already exists.")

        with MongoClient(
            host="127.0.0.1",
            port=27017,
            username=MONITOR_USERNAME,
            password=monitor_password,
            authSource="admin",
            serverSelectionTimeoutMS=5000,
        ) as monitor:
            monitor.admin.command("ping")

            print("PASS: Monitoring authentication")

            monitor.admin.command("serverStatus")

            print("PASS: Monitoring server statistics")

            try:
                monitor[DATABASE_NAME][CHAT_COLLECTION].find_one()

            except OperationFailure as error:
                if error.code != 13:
                    raise

                print("PASS: Business data access denied")

            else:
                raise RuntimeError("Monitoring user has excessive permissions.")

        print("MongoDB monitoring initialization: PASS")

        return 0

    except (OSError, PyMongoError, RuntimeError) as error:
        print(f"MongoDB monitoring initialization: FAIL ({type(error).__name__})")

        return 1


if __name__ == "__main__":
    raise SystemExit(main())
