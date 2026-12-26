"""
Kafka consumer + in-process stream aggregator.

Consumes Avro-serialized sales events (validated against a Confluent Schema
Registry) from Kafka, validates/cleans them, persists them to `raw_sales`,
and keeps 1-minute and 5-minute tumbling-window aggregations (revenue,
orders, AOV, and a simple z-score anomaly flag) in `sales_kpis_1min` /
`sales_kpis_5min`, recomputed from `raw_sales`.

See producer/generate_events.py's module docstring for why Avro + Schema
Registry instead of raw JSON.

Why plain Python instead of Faust/Flink/Spark Streaming: at the throughput
this pipeline is designed for (5-20 events/sec from the simulator), a full
stream-processing framework adds substantial operational weight (its own
Kafka consumer groups, RocksDB state stores, cluster coordination) for no
real benefit. The tradeoff, called out in the README, is that this doesn't
horizontally scale past a single consumer instance without extra
partitioning work.

Delivery semantics: offsets are committed by hand, only after the Postgres
transaction that stores a batch. Window totals are recomputed from
`raw_sales` (deduplicated by transaction_id) for every window a batch
touches, in that same transaction. So a crash at any point replays at most
the uncommitted batch, the replay changes nothing it already stored, and a
late event adds to its window instead of replacing the stored total.

The module is split so the pure aggregation/validation logic (import-safe,
no I/O) can be unit tested independently of Kafka/Postgres/Schema-Registry
connectivity -- see tests/test_consumer.py.
"""

import logging
import os
import statistics
import sys
import time
from datetime import datetime, timedelta, timezone

import alerting
import psycopg2
import psycopg2.extras
from confluent_kafka import DeserializingConsumer, KafkaError, KafkaException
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
ZSCORE_HISTORY = 20        # previous windows of a (region, category) series a z-score compares against
ZSCORE_ANOMALY_THRESHOLD = 2.5
FLUSH_INTERVAL_SECONDS = 15  # how often the batch is stored, windows recomputed and offsets committed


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


class WindowTracker:
    """
    Which tumbling windows of one size (e.g. 1-minute) need work, keyed by
    (window_start, region, category). The totals themselves live in Postgres:
    every flush recomputes the touched windows from raw_sales.
    """

    def __init__(self, size: timedelta):
        self.size = size
        self.touched: set[tuple] = set()   # recompute these from raw_sales at the next flush
        self.unscored: set[tuple] = set()  # score these once their window has ended

    def add_event(self, event: dict) -> None:
        key = (floor_to_window(event["ts"], self.size), event["region"], event["category"])
        self.touched.add(key)
        self.unscored.add(key)  # a late event re-scores an ended window with its corrected total

    def take_touched(self) -> list[tuple]:
        keys, self.touched = sorted(self.touched), set()
        return keys

    def take_ended(self, now: datetime) -> list[tuple]:
        """Windows that have fully elapsed by `now`; they leave the unscored set."""
        ended = sorted(k for k in self.unscored if k[0] + self.size <= now)
        self.unscored.difference_update(ended)
        return ended


def zscore_flag(revenue: float, history: list[float]) -> tuple:
    """(z-score, is_anomalous) of a window's revenue against the series' previous windows."""
    if len(history) < 3:
        return None, False
    stdev = statistics.pstdev(history)
    if stdev == 0:
        return None, False
    zscore = round((revenue - statistics.mean(history)) / stdev, 4)
    return zscore, abs(zscore) >= ZSCORE_ANOMALY_THRESHOLD


# The full total of each touched window, from the deduplicated raw rows: idempotent under replay,
# and a late event adds to its window instead of replacing the stored total.
RECOMPUTE_SQL_TEMPLATE = """
    INSERT INTO {table} (window_start, region, category, revenue, orders, avg_order_value, updated_at)
    SELECT k.window_start, k.region, k.category, SUM(r.revenue), COUNT(*),
           ROUND(SUM(r.revenue) / COUNT(*), 2), now()
    FROM (VALUES %s) AS k (window_start, region, category)
    JOIN raw_sales r
      ON r.region = k.region AND r.category = k.category
     AND r.ts >= k.window_start AND r.ts < k.window_start + INTERVAL '{seconds} seconds'
    GROUP BY k.window_start, k.region, k.category
    ON CONFLICT (window_start, region, category) DO UPDATE SET
        revenue = EXCLUDED.revenue,
        orders = EXCLUDED.orders,
        avg_order_value = EXCLUDED.avg_order_value,
        updated_at = now();
"""

WINDOW_ROW_SQL_TEMPLATE = """
    SELECT revenue, orders, avg_order_value FROM {table}
    WHERE window_start = %s AND region = %s AND category = %s;
"""

HISTORY_SQL_TEMPLATE = """
    SELECT revenue FROM {table}
    WHERE region = %s AND category = %s AND window_start < %s
    ORDER BY window_start DESC LIMIT %s;
"""

SCORE_SQL_TEMPLATE = """
    UPDATE {table} SET revenue_zscore = %s, is_anomalous = %s
    WHERE window_start = %s AND region = %s AND category = %s;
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


def write_raw_batch(cur, events: list[dict]) -> None:
    if not events:
        return
    rows = [
        (e["transaction_id"], e["ts"], e["store_id"], e["region"], e["product_id"],
         e["category"], e["quantity"], e["unit_price"], e["payment_method"], e["is_anomaly"])
        for e in events
    ]
    psycopg2.extras.execute_values(cur, INSERT_RAW_SQL, rows)


def recompute_windows(cur, table: str, size: timedelta, keys: list[tuple]) -> None:
    if not keys:
        return
    sql = RECOMPUTE_SQL_TEMPLATE.format(table=table, seconds=int(size.total_seconds()))
    psycopg2.extras.execute_values(cur, sql, keys, template="(%s::timestamptz, %s, %s)")


def score_windows(cur, table: str, keys: list[tuple]) -> list[dict]:
    """Set the z-score and anomaly flag of ended windows, against the series' previous windows in
    the table (so the history survives restarts). Returns the scored rows, for alerting."""
    rows = []
    for window_start, region, category in keys:
        cur.execute(WINDOW_ROW_SQL_TEMPLATE.format(table=table), (window_start, region, category))
        found = cur.fetchone()
        if found is None:
            continue
        revenue, orders, avg_order_value = float(found[0]), found[1], float(found[2])
        cur.execute(HISTORY_SQL_TEMPLATE.format(table=table), (region, category, window_start, ZSCORE_HISTORY))
        zscore, is_anomalous = zscore_flag(revenue, [float(h) for (h,) in cur.fetchall()])
        cur.execute(SCORE_SQL_TEMPLATE.format(table=table), (zscore, is_anomalous, window_start, region, category))
        rows.append({
            "window_start": window_start, "region": region, "category": category,
            "revenue": revenue, "orders": orders, "avg_order_value": avg_order_value,
            "revenue_zscore": zscore, "is_anomalous": is_anomalous,
        })
    return rows


def commit_offsets(consumer) -> None:
    """Commit the offsets of everything polled so far. Called only after the batch is in Postgres."""
    try:
        consumer.commit(asynchronous=False)
    except KafkaException as e:
        if e.args[0].code() != KafkaError._NO_OFFSET:  # nothing consumed since the last commit
            # The batch is stored; a failed commit only means it is replayed, which is harmless.
            log.warning("offset commit failed (the batch will be replayed): %s", e)


def flush(conn, consumer, raw_batch: list[dict], trackers: dict, now: datetime) -> None:
    """
    One Postgres transaction: store the raw batch, recompute every window it touched from
    raw_sales, and score the windows that have ended. Only then commit the Kafka offsets, so a
    crash before that point replays the batch -- and the replay changes nothing already stored.
    """
    scored = {}
    with conn.cursor() as cur:
        write_raw_batch(cur, raw_batch)
        for table, tracker in trackers.items():
            recompute_windows(cur, table, tracker.size, tracker.take_touched())
            scored[table] = score_windows(cur, table, tracker.take_ended(now))
    conn.commit()
    commit_offsets(consumer)

    for table, rows in scored.items():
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
        # Committed by hand after each Postgres transaction (see flush()): an auto-commit timer
        # could commit offsets of events still buffered in memory, and a crash would lose them.
        "enable.auto.commit": False,
    }
    return DeserializingConsumer(consumer_conf)


def run():
    wait_for_db()
    conn = connect_db()

    consumer = build_consumer()
    consumer.subscribe([KAFKA_TOPIC])

    trackers = {f"sales_kpis_{name}": WindowTracker(size) for name, size in WINDOW_SIZES.items()}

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
                        for tracker in trackers.values():
                            tracker.add_event(event)
                        processed += 1
                    except ValidationError as e:
                        invalid += 1
                        log.warning("dropping invalid event: %s", e)

            now = time.time()
            if now - last_flush >= FLUSH_INTERVAL_SECONDS:
                flush(conn, consumer, raw_batch, trackers, datetime.now(timezone.utc))
                raw_batch = []
                last_flush = now
                log.info("flush complete: processed=%d invalid=%d", processed, invalid)

    except KeyboardInterrupt:
        log.info("shutdown requested")
        # Store what is buffered. Windows still open keep their exact partial totals and are not
        # scored; after a restart their remaining events score them.
        flush(conn, consumer, raw_batch, trackers, datetime.now(timezone.utc))
    finally:
        consumer.close()
        conn.close()
        log.info("consumer stopped: processed=%d invalid=%d", processed, invalid)


if __name__ == "__main__":
    try:
        run()
    except Exception:
        log.exception("consumer crashed")
        sys.exit(1)
