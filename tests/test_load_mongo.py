from datetime import UTC, datetime

from src.ingest.load_mongo import choose_sample, to_document

NOW = datetime(2026, 1, 1, tzinfo=UTC)
ROW = {
    "Date received": "2025-01-31",
    "Product": "Mortgage",
    "Sub-product": "FHA mortgage",
    "Issue": "Closing on a mortgage",
    "Sub-issue": "",
    "Consumer complaint narrative": "",
    "Company public response": "",
    "Company": "Example Bank",
    "State": "CA",
    "ZIP code": "02139",
    "Tags": "Older American, Servicemember",
    "Submitted via": "Web",
    "Date sent to company": "2025-02-01",
    "Company response to consumer": "Closed with explanation",
    "Timely response?": "No",
    "Complaint ID": "123",
}


def test_document_shape():
    document = to_document(ROW, "file.zip", NOW)
    assert document["_id"] == 123
    assert document["date_received"] == datetime(2025, 1, 31, tzinfo=UTC)
    assert document["consumer"]["tags"] == ["Older American", "Servicemember"]
    assert document["consumer"]["zip_code"] == "02139"
    assert document["response"]["timely"] is False


def test_empty_fields_are_left_out():
    document = to_document(ROW, "file.zip", NOW)
    assert "narrative" not in document
    assert "sub" not in document["issue"]


def test_bigger_sample_contains_smaller_one():
    ids = [str(i) for i in range(1000)]
    small = choose_sample(iter(ids), 100, seed=42)
    large = choose_sample(reversed(ids), 200, seed=42)
    assert len(small) == 100
    assert small < large