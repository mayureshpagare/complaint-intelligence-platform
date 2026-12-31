import argparse
from collections.abc import Iterator
import csv
from datetime import UTC, datetime
import hashlib
import heapq
import io
from itertools import batched
import logging
from pathlib import Path
from typing import Any
import zipfile
from pymongo import ReplaceOne
from pymongo.collection import Collection

from src.common.config import layer_path, load_config
from src.common.mongo import get_collection


logger = logging.getLogger(__name__)
BATCH_SIZE = 2_000

def landed_files(config: dict[str, Any]) -> list[Path]:
    source = config["source"]
    source_dir = layer_path(config, "landing") / source["name"]
    paths = []
    for name in source["files"]:
        manifests = sorted(source_dir.glob(f"*/{name}.manifest.json"))
        if not manifests:
            raise FileNotFoundError(
                f"{name} is not in landing. Run: python -m src.ingest.download"
            )
        paths.append(manifests[-1].with_name(name))
    return paths

def read_rows(path: Path) -> Iterator[dict[str, str]]:
    with zipfile.ZipFile(path) as archive:
        csv_name = archive.namelist()[0]
        with archive.open(csv_name) as raw:
            yield from csv.DictReader(
                io.TextIOWrapper(raw, encoding="utf-8", newline="")
            )

def sample_key(complaint_id: str, seed:int) -> bytes:
    return hashlib.sha256(f"{seed}:{complaint_id}".encode()).digest()

def choose_sample(ids: Iterator[str], size: int, seed:int) -> set[str]:
    return set(heapq.nsmallest(size, ids, key=lambda i: sample_key(i, seed)))

def drop_empty(value: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in value.items() if v not in ("", None, [], {})}

def parse_date(text:str) -> datetime | None:
    return datetime.strptime(text, "%Y-%m-%d").replace(tzinfo=UTC) if text else None

def to_document(row:dict[str, str], source_file:str, ingested_at: datetime) -> dict[str, Any]:
    timely = row["Timely response?"]
    return drop_empty(
        {
            "_id": int(row["Complaint ID"]),
            "date_received": parse_date(row["Date received"]),
            "product": drop_empty({"name":row["Product"], "sub": row["Sub-product"]}),
            "issue":drop_empty({"name":row["Issue"], "sub": row["Sub-issue"]}),
            "narrative": row["Consumer complaint narrative"],
            "company": drop_empty(
                {
                    "name": row["Company"],
                    "public_response":row["Company public response"]
                }
            ),
            "consumer": drop_empty(
                {
                    "state":row["State"],
                    "zip_code": row["ZIP code"],
                    "tags": [t.strip() for t in row["Tags"].split(",") if t.strip()]
                }
            ),
            "submitted_via": row["Submitted via"],
            "response": drop_empty(
                {
                    "sent_to_company": parse_date(row["Date sent to company"]),
                    'outcome': row["Company response to consumer"],
                    'timely': timely == "Yes" if timely else None
                }
            ),
            "_source_file": source_file,
            "_ingested_at": ingested_at,
        }
    )

def upsert(collection: Collection, documents: Iterator[dict[str, Any]]) -> tuple[int, int]:
    inserted = replaced = 0
    for batch in batched(documents, BATCH_SIZE):
        operations = [ReplaceOne({"_id": d["_id"]}, d, upsert=True) for d in batch]
        result = collection.bulk_write(operations, ordered=False)
        inserted += result.upserted_count
        replaced += result.matched_count
    return inserted, replaced

def load(config:dict[str, Any], sample_size: int) -> None:
    paths = landed_files(config)
    collection = get_collection(config)

    logger.info("Choosing %d complaints from %d files", sample_size, len(paths))
    all_ids = (row["Complaint ID"] for path in paths for row in read_rows(path))
    sample = choose_sample(all_ids, sample_size, config["run"]["seed"])

    ingested_at = datetime.now(UTC)
    total = 0
    for path in paths:
        documents = (
            to_document(row, path.name, ingested_at)
            for row in read_rows(path)
            if row["Complaint ID"] in sample
        )
        inserted, replaced = upsert(collection, documents)
        total += inserted + replaced
        logger.info("%s: %d inserted, %d replaced", path.name, inserted, replaced)

    if total != len(sample):
        raise RuntimeError(f"Wrote {total} documents but chose {len(sample)}")
    logger.info("Collection now has %d documents", collection.count_documents({}))


def parse_args(default_sample_size: int) -> argparse.Namespace:
    parser = argparse.ArgumentParser(description="Load CFPB complaints into MongoDB")
    parser.add_argument("--sample-size", type=int, default=default_sample_size)
    return parser.parse_args()

if __name__ == "__main__":
    logging.basicConfig(
        level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s"
    )
    settings = load_config()
    load(settings, parse_args(settings["run"]["sample_size"]).sample_size)