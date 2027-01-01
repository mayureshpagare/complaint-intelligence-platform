from datetime import UTC, datetime
import logging
from typing import Any

from pymongo import ASCENDING, IndexModel
from pymongo.collection import Collection

from src.common.config import load_config
from src.common.mongo import get_collection


logger = logging.getLogger(__name__)

INDEXES = [
    IndexModel(
        [("product.name", ASCENDING), ("date_received", ASCENDING)],
        name = "product_date"
    ),
    IndexModel(
        [("company.name", ASCENDING), ("date_received", ASCENDING)],
        name = "company_date"
    )
]

JANUARY_2025 = {
    "$gte": datetime(2025, 1, 1, tzinfo=UTC),
    "$lt": datetime(2025, 2, 1, tzinfo=UTC)
}

EXAMPLE_QUERIES = [
    {"product.name": "Mortgage", "date_received":JANUARY_2025},
    {"company.name": "CITIBANK, N.A.", "date_received":JANUARY_2025},
]

def plan_stages(plan:dict[str, Any]) -> list[str]:
    stages = [plan["stage"]] if "stage" in plan else []
    for key in ("queryPlan", "inputStage"):
        if key in plan:
            stages += plan_stages(plan[key])
    return stages

def explain(collection: Collection,query:dict[str, Any]) -> list[str]:
    result = collection.find(query).explain()
    stages = plan_stages(result["queryPlanner"]["winningPlan"])
    stats = result["executionStats"]
    logger.info(
        "%s | returned %d | documents read %d | imdex keys read %d | %d ms",
        " <- ".join(stages),
        stats["nReturned"],
        stats["totalDocsExamined"],
        stats["totalKeysExamined"],
        stats["executionTimeMillis"],
    )
    return stages

def main() -> None:
    collection = get_collection(load_config())

    logger.info("Before:")
    for query in EXAMPLE_QUERIES:
        explain(collection, query)

    # Safe to re-run: indexes that already exist are left alone
    logger.info("Indexes ready: %s", collection.create_indexes(INDEXES))

    logger.info("After:")
    for query in EXAMPLE_QUERIES:
        if "IXSCAN" not in explain(collection, query):
            raise RuntimeError(f"No index used for {query}")


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    main()