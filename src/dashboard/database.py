from pathlib import Path
from typing import Any

from pymongo import MongoClient
from pymongo.database import Database

from src.insights.schema import (
    ANOMALIES_COLLECTION,
    INSIGHTS_COLLECTION,
    WORK_ITEMS_COLLECTION,
)
from src.serving.schema import (
    AUDIENCE_COLLECTION,
    CHAT_COLLECTION,
    DATABASE_NAME,
    HEALTH_COLLECTION,
)

PROJECT_ROOT = Path(__file__).resolve().parents[2]

READER_SECRET = PROJECT_ROOT / "secrets" / "mongo_reader.txt"

DASHBOARD_COLLECTIONS = (
    CHAT_COLLECTION,
    AUDIENCE_COLLECTION,
    HEALTH_COLLECTION,
    ANOMALIES_COLLECTION,
    INSIGHTS_COLLECTION,
    WORK_ITEMS_COLLECTION,
)


def create_reader_client(
    secret_path: Path = READER_SECRET,
) -> MongoClient[dict[str, Any]]:
    try:
        password = secret_path.read_text(
            encoding="utf-8-sig",
        ).strip()

    except OSError:
        raise RuntimeError(
            "Dashboard database credentials are unavailable.",
        ) from None

    if not password:
        raise RuntimeError(
            "Missing dashboard database credentials.",
        )

    return MongoClient(
        host="127.0.0.1",
        port=27017,
        username="dashboard_reader",
        password=password,
        authSource=DATABASE_NAME,
        serverSelectionTimeoutMS=5000,
        connectTimeoutMS=5000,
        timeoutMS=10000,
        retryWrites=False,
        maxPoolSize=4,
        tz_aware=True,
    )


def verify_dashboard_access(
    database: Database[dict[str, Any]],
) -> None:
    for collection_name in DASHBOARD_COLLECTIONS:
        database[collection_name].find_one(
            {"source": "twitch"},
            {"_id": 1},
        )
