import io
import json
import os
import uuid
from datetime import datetime

import fastavro
from generate_events import (
    CATEGORY_PRODUCTS,
    PAYMENT_METHODS,
    REGIONS,
    build_event,
)

EXPECTED_FIELDS = {
    "transaction_id", "timestamp", "store_id", "region", "product_id",
    "category", "quantity", "unit_price", "payment_method", "is_anomaly",
}

SCHEMA_PATH = os.path.join(
    os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "schemas", "sales_transaction.avsc"
)


def test_event_has_all_required_fields():
    event = build_event()
    assert EXPECTED_FIELDS.issubset(event.keys())


def test_transaction_id_is_valid_uuid():
    event = build_event()
    # raises ValueError if malformed
    uuid.UUID(event["transaction_id"])


def test_timestamp_is_iso8601_parseable():
    event = build_event()
    datetime.fromisoformat(event["timestamp"])


def test_region_and_category_are_from_known_sets():
    event = build_event()
    assert event["region"] in REGIONS
    assert event["category"] in CATEGORY_PRODUCTS
    assert event["product_id"] in CATEGORY_PRODUCTS[event["category"]]


def test_payment_method_is_known():
    event = build_event()
    assert event["payment_method"] in PAYMENT_METHODS


def test_quantity_and_price_are_positive():
    for _ in range(200):
        event = build_event()
        assert event["quantity"] > 0
        assert event["unit_price"] >= 0


def test_store_id_in_expected_range():
    for _ in range(200):
        event = build_event()
        assert 1 <= event["store_id"] <= 25


def test_anomalies_occur_at_roughly_configured_rate():
    # ANOMALY_RATE defaults to 0.03; over a large sample the observed rate
    # should land in a generous band around it without being flaky.
    n = 3000
    anomalies = sum(1 for _ in range(n) if build_event()["is_anomaly"])
    rate = anomalies / n
    assert 0.005 <= rate <= 0.10


# ---------- Avro schema compatibility ----------

def _load_avro_schema():
    with open(SCHEMA_PATH) as f:
        return fastavro.parse_schema(json.load(f))


def test_avro_schema_file_is_valid():
    # parse_schema raises on malformed/inconsistent Avro schemas
    schema = _load_avro_schema()
    field_names = {f["name"] for f in schema["fields"]}
    assert field_names == EXPECTED_FIELDS


def test_generated_events_round_trip_through_avro_schema():
    schema = _load_avro_schema()
    for _ in range(50):
        event = build_event()
        buf = io.BytesIO()
        fastavro.schemaless_writer(buf, schema, event)
        buf.seek(0)
        decoded = fastavro.schemaless_reader(buf, schema)
        assert decoded == event

