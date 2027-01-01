import logging
import time
from typing import Any

from pymongo.collection import Collection

from src.common.config import load_config
from src.common.mongo import get_collection

logger = logging.getLogger(__name__)

Pipeline = list[dict[str, Any]]


def monthly_volume_by_product() -> Pipeline:
    month = {"$dateTrunc": {"date": "$date_received", "unit": "month"}}
    return [
        {
            "$group": {
                "_id": {"product": "$product.name", "month": month},
                "complaints": {"$sum": 1},
            }
        },
        {"$sort": {"_id.product": 1, "_id.month": 1}},
        {
            "$project": {
                "_id": 0,
                "product": "$_id.product",
                "month": {"$dateToString": {"date": "$_id.month", "format": "%Y-%m"}},
                "complaints": 1,
            }
        },
    ]


def relief_rate_by_company(min_complaints: int = 200) -> Pipeline:
    got_relief = {"$eq": ["$response.outcome", "Closed with monetary relief"]}
    return [
        # "In progress" has no result yet, so it can't count for or against
        {"$match": {"response.outcome": {"$ne": "In progress"}}},
        {
            "$group": {
                "_id": "$company.name",
                "complaints": {"$sum": 1},
                "with_relief": {"$sum": {"$cond": [got_relief, 1, 0]}},
            }
        },
        # Like HAVING in SQL: a rate from a handful of complaints is noise
        {"$match": {"complaints": {"$gte": min_complaints}}},
        {
            "$project": {
                "_id": 0,
                "company": "$_id",
                "complaints": 1,
                "relief_pct": {
                    "$round": [
                        {
                            "$multiply": [
                                100,
                                {"$divide": ["$with_relief", "$complaints"]},
                            ]
                        },
                        1,
                    ]
                },
            }
        },
        {"$sort": {"relief_pct": -1, "company": 1}},
    ]


def days_to_company_by_state(min_complaints: int = 200) -> Pipeline:
    days = {
        "$dateDiff": {
            "startDate": "$date_received",
            "endDate": "$response.sent_to_company",
            "unit": "day",
        }
    }
    return [
        {"$match": {"consumer.state": {"$exists": True}}},
        {"$project": {"state": "$consumer.state", "days": days}},
        {
            "$group": {
                "_id": "$state",
                "complaints": {"$sum": 1},
                "median_days": {"$median": {"input": "$days", "method": "approximate"}},
                "mean_days": {"$avg": "$days"},
                "not_same_day": {"$sum": {"$cond": [{"$gt": ["$days", 0]}, 1, 0]}},
            }
        },
        {"$match": {"complaints": {"$gte": min_complaints}}},
        {
            "$project": {
                "_id": 0,
                "state": "$_id",
                "complaints": 1,
                "median_days": 1,
                "mean_days": {"$round": ["$mean_days", 2]},
                "not_same_day_pct": {
                    "$round": [
                        {
                            "$multiply": [
                                100,
                                {"$divide": ["$not_same_day", "$complaints"]},
                            ]
                        },
                        1,
                    ]
                },
            }
        },
        {"$sort": {"mean_days": -1, "state": 1}},
    ]


def run_report(
    collection: Collection, title: str, pipeline: Pipeline
) -> list[dict[str, Any]]:
    start = time.perf_counter()
    rows = list(collection.aggregate(pipeline))
    logger.info("%s: %d rows in %.2f s", title, len(rows), time.perf_counter() - start)
    for row in rows[:5]:
        logger.info("  %s", row)
    return rows


def main() -> None:
    collection = get_collection(load_config())
    run_report(collection, "Monthly volume by product", monthly_volume_by_product())
    run_report(collection, "Monetary relief rate by company", relief_rate_by_company())
    run_report(collection, "Days to reach the company", days_to_company_by_state())


if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    main()