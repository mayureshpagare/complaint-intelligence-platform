from typing import Any

from pymongo import MongoClient, WriteConcern
from pymongo.collection import Collection

from src.common.config import require_env


def get_collection(config: dict[str, Any]) -> Collection:
    mongo = config["mongo"]
    client = MongoClient(
        require_env(mongo["uri_env"]),
        serverSelectionTimeoutMS=15_000,
        tz_aware=True
    )
    client.admin.command("ping")
    return client[mongo["database"]].get_collection(
        mongo['collection'], write_concern=WriteConcern("majority")
    )