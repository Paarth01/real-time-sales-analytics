"""
Synthetic sales event generator.

Emits JSON events to a Kafka topic at a configurable rate to simulate a live
retail transaction stream.

Distribution note: rather than pulling a live Kaggle dataset (Superstore /
Olist) at runtime -- which would require bundling credentials and a network
dependency into a container that's supposed to "just work" offline -- the
category/region/product/payment-method distributions below are modeled on
the well-known shape of those public datasets (Superstore's category mix and
regional split in particular). If you want the generator to draw from the
actual CSV, drop it at producer/data/superstore.csv and swap
`build_event()`'s sampling for a row draw from that file; the schema and
Kafka-emission logic don't need to change.
"""

import json
import logging
import os
import random
import signal
import sys
import time
import uuid
from datetime import datetime, timezone

from confluent_kafka import Producer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s producer %(levelname)s %(message)s",
)
log = logging.getLogger("producer")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "sales_transactions")
EVENTS_PER_SECOND = float(os.environ.get("EVENTS_PER_SECOND", "10"))
ANOMALY_RATE = float(os.environ.get("ANOMALY_RATE", "0.03"))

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


def delivery_report(err, msg):
    if err is not None:
        log.error("delivery failed: %s", err)


def run():
    producer_conf = {"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS}
    producer = Producer(producer_conf)

    interval = 1.0 / EVENTS_PER_SECOND if EVENTS_PER_SECOND > 0 else 1.0
    log.info(
        "starting producer: topic=%s rate=%.1f/s anomaly_rate=%.2f",
        KAFKA_TOPIC, EVENTS_PER_SECOND, ANOMALY_RATE,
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
            KAFKA_TOPIC,
            key=event["transaction_id"],
            value=json.dumps(event),
            callback=delivery_report,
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
