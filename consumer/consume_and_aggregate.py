"""
Kafka consumer + in-process stream aggregator.

Consumes Avro-serialized sales events (validated against a Confluent Schema
Registry) from Kafka, validates/cleans them, persists them to `raw_sales`,
and maintains 1-minute and 5-minute tumbling-window aggregations (revenue,
orders, AOV, and a simple z-score anomaly flag) that are upserted into
`sales_kpis_1min` / `sales_kpis_5min`.

See producer/generate_events.py's module docstring for why Avro + Schema
Registry instead of raw JSON.

Why plain Python instead of Faust/Flink/Spark Streaming: at the throughput
this pipeline is designed for (5-20 events/sec from the simulator), a full
stream-processing framework adds substantial operational weight (its own
Kafka consumer groups, RocksDB state stores, cluster coordination) for no
real benefit -- a dict keyed by (window_start, region, category) held in
process memory is sufficient window state, and tumbling windows make the
upsert idempotent (safe to recompute/reflush on reprocessing). The tradeoff,
called out in the README, is that this doesn't horizontally scale past a
single consumer instance without extra partitioning work.

The module is split so the pure aggregation/validation logic (import-safe,
no I/O) can be unit tested independently of Kafka/Postgres/Schema-Registry
connectivity -- see tests/test_consumer.py.
"""

import logging
import os
import statistics
import sys
import time
from collections import defaultdict, deque
from datetime import datetime, timedelta, timezone

import alerting
import psycopg2
import psycopg2.extras
from confluent_kafka import DeserializingConsumer, KafkaError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.serialization import StringDeserializer

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s consumer %(levelname)s %(message)s",
)
log = logging.getLogger("consumer")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:29092")
KAFKA_TOPIC = os.environ.get("KAFKA_TOPIC", "sales_transactions")
KAFKA_CONSUMER_GROUP = os.environ.get("KAFKA_CONSUMER_GROUP", "sales-aggregator")
SCHEMA_REGISTRY_URL = os.environ.get("SCHEMA_REGISTRY_URL", "http://localhost:8081")

def _find_schema_path() -> str:
    override = os.environ.get("SCHEMA_PATH")
    if override:
        return override
    here = os.path.dirname(os.path.abspath(__file__))
    candidates = [
        os.path.join(here, "schemas", "sales_transaction.avsc"),        # Docker: schemas/ copied alongside script
        os.path.join(here, "..", "schemas", "sales_transaction.avsc"),  # local repo: consumer/../schemas
    ]
    for c in candidates:
        if os.path.exists(c):
            return c
    return candidates[0]  # fall through so the eventual FileNotFoundError points at the expected location


SCHEMA_PATH = _find_schema_path()

POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "sales_analytics")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "sales")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "sales_dev_password")

REQUIRED_FIELDS = {
    "transaction_id": str,
    "timestamp": str,
    "store_id": int,
    "region": str,
    "product_id": str,
    "category": str,
    "quantity": (int, float),
    "unit_price": (int, float),
    "payment_method": str,
}

WINDOW_SIZES = {
    "1min": timedelta(minutes=1),
    "5min": timedelta(minutes=5),
}
ZSCORE_HISTORY = 20        # number of past windows kept per (region, category) key for z-score
ZSCORE_ANOMALY_THRESHOLD = 2.5
FLUSH_INTERVAL_SECONDS = 15  # how often completed windows are flushed to Postgres


class ValidationError(Exception):
    pass


def validate_event(event: dict) -> dict:
    """Validate and lightly normalize a raw event dict. Raises ValidationError on failure."""
    if not isinstance(event, dict):
        raise ValidationError("event is not a JSON object")

    for field, expected_type in REQUIRED_FIELDS.items():
        if field not in event or event[field] is None:
            raise ValidationError(f"missing required field: {field}")
        if not isinstance(event[field], expected_type):
            raise ValidationError(f"field {field} has wrong type: {type(event[field])}")

    if event["quantity"] <= 0:
        raise ValidationError("quantity must be > 0")
    if event["unit_price"] < 0:
        raise ValidationError("unit_price must be >= 0")

    try:
        ts = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))
    except ValueError as e:
        raise ValidationError(f"unparseable timestamp: {e}")
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)

    return {
        "transaction_id": event["transaction_id"],
        "ts": ts,
        "store_id": int(event["store_id"]),
        "region": event["region"],
        "product_id": event["product_id"],
        "category": event["category"],
        "quantity": int(event["quantity"]),
        "unit_price": float(event["unit_price"]),
        "payment_method": event["payment_method"],
        "is_anomaly": bool(event.get("is_anomaly", False)),
    }


def floor_to_window(ts: datetime, size: timedelta) -> datetime:
    """Floor a UTC timestamp to the start of its tumbling window."""
    epoch = datetime(1970, 1, 1, tzinfo=timezone.utc)
    delta_seconds = (ts - epoch).total_seconds()
    size_seconds = size.total_seconds()
    floored = (delta_seconds // size_seconds) * size_seconds
    return epoch + timedelta(seconds=floored)


class WindowAggregator:
    """
    Holds in-memory tumbling-window state for a single window size
    (e.g. 1-minute), keyed by (window_start, region, category).
    """

    def __init__(self, size: timedelta):
        self.size = size
        self.windows: dict[tuple, dict] = defaultdict(lambda: {"revenue": 0.0, "orders": 0})
        self.history: dict[tuple, deque] = defaultdict(lambda: deque(maxlen=ZSCORE_HISTORY))

    def add_event(self, event: dict) -> None:
        window_start = floor_to_window(event["ts"], self.size)
        key = (window_start, event["region"], event["category"])
        revenue = event["quantity"] * event["unit_price"]
        self.windows[key]["revenue"] += revenue
        self.windows[key]["orders"] += 1

    def pop_completed_windows(self, now: datetime) -> list[dict]:
        """
        Return finalized window rows (window has fully elapsed) and remove
        them from in-memory state, recording revenue into z-score history
        for the (region, category) series first.
        """
        completed = []
        cutoff = floor_to_window(now, self.size) - self.size  # only windows strictly before current

        for key in list(self.windows.keys()):
            window_start, region, category = key
            if window_start > cutoff:
                continue

            stats = self.windows.pop(key)
            revenue = round(stats["revenue"], 2)
            orders = stats["orders"]
            avg_order_value = round(revenue / orders, 2) if orders else 0.0

            series_key = (region, category)
            hist = self.history[series_key]
            zscore = None
            is_anomalous = False
            if len(hist) >= 3:
                mean = statistics.mean(hist)
                stdev = statistics.pstdev(hist)
                if stdev > 0:
                    zscore = round((revenue - mean) / stdev, 4)
                    is_anomalous = abs(zscore) >= ZSCORE_ANOMALY_THRESHOLD
            hist.append(revenue)

            completed.append({
                "window_start": window_start,
                "region": region,
                "category": category,
                "revenue": revenue,
                "orders": orders,
                "avg_order_value": avg_order_value,
                "revenue_zscore": zscore,
                "is_anomalous": is_anomalous,
            })

        return completed


UPSERT_SQL_TEMPLATE = """
    INSERT INTO {table} (window_start, region, category, revenue, orders,
                          avg_order_value, revenue_zscore, is_anomalous, updated_at)
    VALUES %s
    ON CONFLICT (window_start, region, category) DO UPDATE SET
        revenue = EXCLUDED.revenue,
        orders = EXCLUDED.orders,
        avg_order_value = EXCLUDED.avg_order_value,
        revenue_zscore = EXCLUDED.revenue_zscore,
        is_anomalous = EXCLUDED.is_anomalous,
        updated_at = now();
"""

INSERT_RAW_SQL = """
    INSERT INTO raw_sales (transaction_id, ts, store_id, region, product_id,
                            category, quantity, unit_price, payment_method, is_anomaly)
    VALUES %s
    ON CONFLICT (transaction_id) DO NOTHING;
"""


def connect_db():
    return psycopg2.connect(
        host=POSTGRES_HOST,
        port=POSTGRES_PORT,
        dbname=POSTGRES_DB,
        user=POSTGRES_USER,
        password=POSTGRES_PASSWORD,
    )


def write_raw_batch(conn, events: list[dict]) -> None:
    if not events:
        return
    rows = [
        (e["transaction_id"], e["ts"], e["store_id"], e["region"], e["product_id"],
         e["category"], e["quantity"], e["unit_price"], e["payment_method"], e["is_anomaly"])
        for e in events
    ]
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, INSERT_RAW_SQL, rows)
    conn.commit()


def flush_windows(conn, table: str, rows: list[dict]) -> None:
    if not rows:
        return
    values = [
        (r["window_start"], r["region"], r["category"], r["revenue"], r["orders"],
         r["avg_order_value"], r["revenue_zscore"], r["is_anomalous"], datetime.now(timezone.utc))
        for r in rows
    ]
    sql = UPSERT_SQL_TEMPLATE.format(table=table)
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, sql, values)
    conn.commit()
    for r in rows:
        if r["is_anomalous"]:
            log.warning(
                "ANOMALY window=%s region=%s category=%s revenue=%.2f zscore=%s",
                r["window_start"], r["region"], r["category"], r["revenue"], r["revenue_zscore"],
            )
    alerting.dispatch_alerts(rows, table_name=table)


def wait_for_db(max_attempts: int = 20, delay: float = 3.0):
    for attempt in range(1, max_attempts + 1):
        try:
            conn = connect_db()
            conn.close()
            return
        except psycopg2.OperationalError as e:
            log.info("waiting for postgres (attempt %d/%d): %s", attempt, max_attempts, e)
            time.sleep(delay)
    raise RuntimeError("postgres not reachable after retries")


def load_schema_str() -> str:
    with open(SCHEMA_PATH, "r") as f:
        return f.read()


def build_consumer() -> DeserializingConsumer:
    schema_registry_client = SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})
    avro_deserializer = AvroDeserializer(schema_registry_client, load_schema_str())
    consumer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": KAFKA_CONSUMER_GROUP,
        "key.deserializer": StringDeserializer("utf_8"),
        "value.deserializer": avro_deserializer,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    }
    return DeserializingConsumer(consumer_conf)


def run():
    wait_for_db()
    conn = connect_db()

    consumer = build_consumer()
    consumer.subscribe([KAFKA_TOPIC])

    aggregators = {name: WindowAggregator(size) for name, size in WINDOW_SIZES.items()}
    table_names = {"1min": "sales_kpis_1min", "5min": "sales_kpis_5min"}

    raw_batch: list[dict] = []
    last_flush = time.time()
    processed, invalid = 0, 0

    log.info(
        "consumer started: topic=%s group=%s schema_registry=%s",
        KAFKA_TOPIC, KAFKA_CONSUMER_GROUP, SCHEMA_REGISTRY_URL,
    )

    running = True
    try:
        while running:
            try:
                msg = consumer.poll(timeout=1.0)
            except Exception as e:
                # SerializationError and friends: a message on the topic didn't match
                # the registered schema. Log and skip rather than crashing the loop.
                invalid += 1
                log.warning("dropping unparseable message: %s", e)
                continue

            if msg is not None:
                if msg.error():
                    if msg.error().code() != KafkaError._PARTITION_EOF:
                        log.error("kafka error: %s", msg.error())
                else:
                    try:
                        raw_event = msg.value()  # already a dict, deserialized by AvroDeserializer
                        event = validate_event(raw_event)
                        raw_batch.append(event)
                        for agg in aggregators.values():
                            agg.add_event(event)
                        processed += 1
                    except ValidationError as e:
                        invalid += 1
                        log.warning("dropping invalid event: %s", e)

            now = time.time()
            if now - last_flush >= FLUSH_INTERVAL_SECONDS:
                write_raw_batch(conn, raw_batch)
                raw_batch = []
                now_dt = datetime.now(timezone.utc)
                for name, agg in aggregators.items():
                    completed = agg.pop_completed_windows(now_dt)
                    flush_windows(conn, table_names[name], completed)
                last_flush = now
                log.info("flush complete: processed=%d invalid=%d", processed, invalid)

    except KeyboardInterrupt:
        log.info("shutdown requested")
    finally:
        write_raw_batch(conn, raw_batch)
        now_dt = datetime.now(timezone.utc) + timedelta(minutes=5)  # force-flush remaining windows on exit
        for name, agg in aggregators.items():
            completed = agg.pop_completed_windows(now_dt)
            flush_windows(conn, table_names[name], completed)
        consumer.close()
        conn.close()
        log.info("consumer stopped: processed=%d invalid=%d", processed, invalid)


if __name__ == "__main__":
    try:
        run()
    except Exception:
        log.exception("consumer crashed")
        sys.exit(1)
