"""
Synthetic sales event generator.

Emits Avro-serialized events (registered against a Confluent Schema
Registry) to a Kafka topic at a configurable rate, simulating a live retail
transaction stream.

Why Avro + Schema Registry over raw JSON: JSON gives zero enforcement that
the consumer and producer agree on field names/types -- a producer typo or a
field rename silently produces malformed events the consumer either crashes
on or silently drops, and you only find out at runtime, possibly after
you've been ingesting garbage for hours. Avro registers the schema once
against the registry, both sides validate against it, and schema evolution
(e.g. the `is_anomaly` field below, which has a `default: false` specifically
so old consumers reading new data and new consumers reading old data both
work) is a first-class, checked operation rather than a hope. The tradeoff
is operational: one more service to run (`schema-registry` in
docker-compose.yml), and messages are no longer human-readable off the wire
without a schema-aware tool (`kafka-avro-console-consumer`, not plain
`kafka-console-consumer`).

Distribution note: rather than pulling a live Kaggle dataset (Superstore /
Olist) at runtime, the category/region/product/payment-method distributions
below are modeled on the well-known shape of those public datasets.
"""

import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import SerializingProducer
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroSerializer
from confluent_kafka.serialization import StringSerializer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s producer %(levelname)s %(message)s",
)
log = logging.getLogger("producer")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "sales_transactions")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")
EVENTS_PER_SECOND = float(os.environ.get("EVENTS_PER_SECOND", "10"))
ANOMALY_RATE = float(os.environ.get("ANOMALY_RATE", "0.03"))

def _find_schema_path() -> str:
    override = os.environ.get("SCHEMA_PATH")
    if override:
        return override
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, "schemas", "sales_transaction.avsc"),        # Docker: schemas/ copied alongside script
        os.path.join(here, "..", "schemas", "sales_transaction.avsc"),  # local repo: producer/../schemas
    ]
    for c in candidates:
        if os.path.exists(c):
            return c
    return candidates[0]  # fall through so the eventual FileNotFoundError points at the expected location


SCHEMA_PATH = _find_schema_path()

# Modeled on Superstore-style category/region weighting.
REGIONS = ["West", "East", "Central", "South"]
REGION_WEIGHTS = [0.32, 0.29, 0.22, 0.17]

CATEGORY_PRODUCTS = {
    "Furniture": ["FUR-CHAIR-01", "FUR-DESK-02", "FUR-BOOKCASE-03", "FUR-TABLE-04"],
    "Office Supplies": ["OFF-PAPER-01", "OFF-BINDER-02", "OFF-STORAGE-03", "OFF-LABEL-04", "OFF-PEN-05"],
    "Technology": ["TEC-PHONE-01", "TEC-COPIER-02", "TEC-ACCESS-03", "TEC-MACHINE-04"],
}
CATEGORY_WEIGHTS = [0.21, 0.60, 0.19]  # Office Supplies dominates by order count, Superstore-style

BASE_PRICE_RANGE = {
    "Furniture": (60.0, 900.0),
    "Office Supplies": (2.0, 120.0),
    "Technology": (50.0, 1500.0),
}

PAYMENT_METHODS = ["credit_card", "debit_card", "digital_wallet", "cash"]
PAYMENT_WEIGHTS = [0.52, 0.23, 0.18, 0.07]

NUM_STORES = 25


def weighted_choice(options, weights):
    return random.choices(options, weights=weights, k=1)[0]


def build_event() -> dict:
    """Construct a single synthetic sales event, occasionally injecting an anomaly."""
    category = weighted_choice(list(CATEGORY_PRODUCTS.keys()), CATEGORY_WEIGHTS)
    product_id = random.choice(CATEGORY_PRODUCTS[category])
    region = weighted_choice(REGIONS, REGION_WEIGHTS)
    store_id = random.randint(1, NUM_STORES)
    payment_method = weighted_choice(PAYMENT_METHODS, PAYMENT_WEIGHTS)

    lo, hi = BASE_PRICE_RANGE[category]
    unit_price = round(random.uniform(lo, hi), 2)
    quantity = random.choices([1, 2, 3, 4, 5], weights=[0.55, 0.22, 0.12, 0.07, 0.04])[0]

    is_anomaly = random.random() < ANOMALY_RATE
    if is_anomaly:
        # Two anomaly flavors: a price spike, or a bulk order.
        if random.random() < 0.5:
            unit_price = round(unit_price * random.uniform(4, 10), 2)
        else:
            quantity = random.randint(20, 100)

    event = {
        "transaction_id": str(uuid.uuid4()),
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "store_id": store_id,
        "region": region,
        "product_id": product_id,
        "category": category,
        "quantity": quantity,
        "unit_price": unit_price,
        "payment_method": payment_method,
        "is_anomaly": is_anomaly,
    }
    return event


def load_schema_str() -> str:
    with open(SCHEMA_PATH, "r") as f:
        return f.read()


def build_producer() -> SerializingProducer:
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_serializer = AvroSerializer(
        schema_registry_client,
        load_schema_str(),
        conf={"auto.register.schemas": True},
    )
    producer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "key.serializer": StringSerializer("utf_8"),
        "value.serializer": avro_serializer,
    }
    return SerializingProducer(producer_conf)


def delivery_report(err, msg):
    if err is not None:
        log.error("delivery failed: %s", err)


def run():
    producer = build_producer()

    interval = 1.0 / EVENTS_PER_SECOND if EVENTS_PER_SECOND > 0 else 1.0
    log.info(
        "starting producer: topic=%s rate=%.1f/s anomaly_rate=%.2f schema_registry=%s",
        KAFKA_TOPIC, EVENTS_PER_SECOND, ANOMALY_RATE, SCHEMA_REGISTRY_URL,
    )

    running = True

    def handle_shutdown(signum, frame):
        nonlocal running
        log.info("shutdown signal received, flushing producer...")
        running = False

    signal.signal(signal.SIGTERM, handle_shutdown)
    signal.signal(signal.SIGINT, handle_shutdown)

    sent = 0
    while running:
        event = build_event()
        producer.produce(
            topic=KAFKA_TOPIC,
            key=event["transaction_id"],
            value=event,
            on_delivery=delivery_report,
        )
        producer.poll(0)
        sent += 1
        if sent % 100 == 0:
            log.info("sent %d events", sent)
        time.sleep(interval)

    producer.flush(10)
    log.info("producer stopped, total sent=%d", sent)


if __name__ == "__main__":
    try:
        run()
    except Exception:
        log.exception("producer crashed")
        sys.exit(1)

