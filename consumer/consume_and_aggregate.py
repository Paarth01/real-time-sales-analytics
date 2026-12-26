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
import math
import os
import signal
import statistics
import sys
import time
import uuid
from datetime import datetime, timedelta, timezone
from decimal import ROUND_HALF_UP, Decimal, InvalidOperation

import alerting
import psycopg2
import psycopg2.errors
import psycopg2.extras
import requests
from confluent_kafka import DeserializingConsumer, KafkaError, KafkaException
from confluent_kafka.error import ConsumeError, KeyDeserializationError, ValueDeserializationError
from confluent_kafka.schema_registry import SchemaRegistryClient
from confluent_kafka.schema_registry.avro import AvroDeserializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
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
UNSCORED_LOOKBACK = timedelta(days=1)  # on startup, score ended windows this recent that were never scored

# Limits of the columns in db/init.sql. An event Postgres would reject must be rejected here: offsets
# are committed only after the batch is stored, so a value the database refuses would stall the
# consumer on that batch for good.
INT_MAX = 2**31 - 1                       # INTEGER
CENT = Decimal("0.01")
MAX_UNIT_PRICE = Decimal("99999999.99")   # unit_price NUMERIC(10, 2)
MAX_REVENUE = Decimal("9999999999.99")    # revenue NUMERIC(12, 2) = quantity * unit_price
MAX_TEXT = 200                            # region/category/... are indexed; a btree entry holds about 2.7 kB
YEARS = (1970, 9998)                      # window arithmetic must not overflow Python's datetime
ZSCORE_LIMIT = 9999.9999                  # revenue_zscore NUMERIC(8, 4)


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

    for field in ("transaction_id", "region", "product_id", "category", "payment_method"):
        if "\x00" in event[field]:
            raise ValidationError(f"field {field} contains a NUL character")
        if len(event[field]) > MAX_TEXT:
            raise ValidationError(f"field {field} is longer than {MAX_TEXT} characters")
    try:
        transaction_id = str(uuid.UUID(event["transaction_id"]))  # canonical: Postgres rejects urn:uuid:... etc.
    except ValueError:
        raise ValidationError("transaction_id is not a UUID")
    if not -INT_MAX - 1 <= event["store_id"] <= INT_MAX:
        raise ValidationError("store_id is out of range")
    if not (math.isfinite(event["quantity"]) and math.isfinite(event["unit_price"])):
        raise ValidationError("quantity and unit_price must be finite")
    if int(event["quantity"]) <= 0:
        raise ValidationError("quantity must be > 0")
    if int(event["quantity"]) > INT_MAX:
        raise ValidationError("quantity is out of range")
    # the price as Postgres stores it: NUMERIC(10, 2) rounds the decimal text of the float half up
    try:
        price = Decimal(repr(event["unit_price"])).quantize(CENT, ROUND_HALF_UP)
    except InvalidOperation:  # |price| >= 1e26 doesn't fit Decimal's 28 digits with 2 decimals
        raise ValidationError("unit_price is too large to store")
    if price < 0:
        raise ValidationError("unit_price must be >= 0")
    if price > MAX_UNIT_PRICE or int(event["quantity"]) * price > MAX_REVENUE:
        raise ValidationError("unit_price or revenue is too large to store")

    try:
        ts = datetime.fromisoformat(event["timestamp"].replace("Z", "+00:00"))
    except ValueError as e:
        raise ValidationError(f"unparseable timestamp: {e}")
    if not YEARS[0] <= ts.year <= YEARS[1]:
        raise ValidationError(f"timestamp year {ts.year} is out of range")
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=timezone.utc)
    ts = ts.astimezone(timezone.utc)  # Postgres rejects offsets of 16 h or more, or with fractional seconds

    return {
        "transaction_id": transaction_id,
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

    def due(self, now: datetime) -> tuple[list[tuple], list[tuple]]:
        """(windows to recompute, ended windows to score) for one flush. They stay pending until
        done() is called after the flush commits, so a failed or interrupted flush loses nothing."""
        ended = sorted(k for k in self.unscored if k[0] + self.size <= now)
        return sorted(self.touched), ended

    def done(self, touched: list[tuple], ended: list[tuple]) -> None:
        self.touched.difference_update(touched)
        self.unscored.difference_update(ended)


def zscore_flag(revenue: float, history: list[float]) -> tuple:
    """(z-score, is_anomalous) of a window's revenue against the series' previous windows."""
    if len(history) < 3:
        return None, False
    stdev = statistics.pstdev(history)
    if stdev == 0:
        return None, False
    zscore = round((revenue - statistics.mean(history)) / stdev, 4)
    # clamped to what revenue_zscore NUMERIC(8, 4) holds; anything this far out is anomalous anyway
    zscore = max(-ZSCORE_LIMIT, min(ZSCORE_LIMIT, zscore))
    return zscore, abs(zscore) >= ZSCORE_ANOMALY_THRESHOLD


# The full total of each touched window, from the deduplicated raw rows: idempotent under replay,
# and a late event adds to its window instead of replacing the stored total. LATERAL makes it one
# index range scan on raw_sales.ts per window instead of a scan of the whole table.
RECOMPUTE_SQL_TEMPLATE = """
    INSERT INTO {table} (window_start, region, category, revenue, orders, avg_order_value, updated_at)
    SELECT k.window_start, k.region, k.category, w.revenue, w.orders, ROUND(w.revenue / w.orders, 2), now()
    FROM (VALUES %s) AS k (window_start, region, category)
    CROSS JOIN LATERAL (
        SELECT SUM(r.revenue) AS revenue, COUNT(*) AS orders
        FROM raw_sales r
        WHERE r.ts >= k.window_start AND r.ts < k.window_start + INTERVAL '{seconds} seconds'
          AND r.region = k.region AND r.category = k.category
    ) w
    WHERE w.orders > 0
    ON CONFLICT (window_start, region, category) DO UPDATE SET
        revenue = EXCLUDED.revenue,
        orders = EXCLUDED.orders,
        avg_order_value = EXCLUDED.avg_order_value,
        updated_at = now()
    WHERE ({table}.revenue, {table}.orders) IS DISTINCT FROM (EXCLUDED.revenue, EXCLUDED.orders);
"""

DELETE_WINDOW_SQL_TEMPLATE = """
    DELETE FROM {table} WHERE window_start = %s AND region = %s AND category = %s;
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
    UPDATE {table} SET revenue_zscore = %(z)s, is_anomalous = %(a)s, scored_at = now()
    WHERE window_start = %(w)s AND region = %(r)s AND category = %(c)s
      AND (scored_at IS NULL OR updated_at > scored_at
           OR revenue_zscore IS DISTINCT FROM %(z)s::numeric OR is_anomalous IS DISTINCT FROM %(a)s);
"""

COLUMNS_PRESENT_SQL = """
    SELECT count(*) FROM information_schema.columns
    WHERE table_schema = current_schema() AND table_name IN ('sales_kpis_1min', 'sales_kpis_5min')
      AND column_name IN ('scored_at', 'pushed_at');
"""

UNSCORED_SQL_TEMPLATE = """
    SELECT window_start, region, category FROM {table}
    WHERE scored_at IS NULL AND window_start > %s;
"""

# db/migrations/001_kpi_delivery_state.sql (tests/test_consumer.py keeps the two identical). Run at
# startup so a database created before these columns existed upgrades itself; every statement is
# idempotent.
MIGRATION_SQL = """-- Delivery state for sales_kpis_1min / sales_kpis_5min.
-- scored_at: when the consumer last scored the window (NULL while it is open or was never scored).
-- pushed_at: the scored_at value push_to_powerbi.py last delivered (NULL if never pushed).
-- Idempotent. The columns are added once; rows that already existed then are backfilled as scored
-- and pushed (their windows were scored before this migration), so an upgrade re-scores, re-alerts
-- and re-pushes nothing. The consumer runs this at startup only if a column is missing.
DO $$
DECLARE
    t TEXT;
    size INTERVAL;
BEGIN
    FOR t, size IN VALUES ('sales_kpis_1min', INTERVAL '1 minute'), ('sales_kpis_5min', INTERVAL '5 minutes') LOOP
        IF NOT EXISTS (SELECT 1 FROM information_schema.columns
                       WHERE table_schema = current_schema() AND table_name = t AND column_name = 'scored_at') THEN
            EXECUTE format('ALTER TABLE %I ADD COLUMN scored_at TIMESTAMPTZ, ADD COLUMN pushed_at TIMESTAMPTZ', t);
            EXECUTE format('UPDATE %I SET scored_at = updated_at, pushed_at = updated_at WHERE window_start + $1 <= now()', t)
                USING size;
        END IF;
    END LOOP;
END $$;
CREATE INDEX IF NOT EXISTS idx_kpis_1min_unpushed ON sales_kpis_1min (window_start, region, category)
    WHERE scored_at IS NOT NULL AND pushed_at IS DISTINCT FROM scored_at;
"""

INSERT_RAW_SQL = """
    INSERT INTO raw_sales (transaction_id, ts, store_id, region, product_id,
                            category, quantity, unit_price, payment_method, is_anomaly)
    VALUES %s
    ON CONFLICT (transaction_id) DO NOTHING;
"""

# Errors that come from the data, not from the database being unavailable: retrying the same batch
# would fail the same way forever.
REJECTED = (psycopg2.DataError, psycopg2.IntegrityError, psycopg2.errors.ProgramLimitExceeded, ValueError)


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


def score_window(cur, table: str, key: tuple):
    """Set the z-score and anomaly flag of an ended window, against the series' previous windows in
    the table (so the history survives restarts). Returns the scored row, for alerting, or None if
    the window is gone or nothing about it changed since it was last scored."""
    window_start, region, category = key
    cur.execute(WINDOW_ROW_SQL_TEMPLATE.format(table=table), key)
    found = cur.fetchone()
    if found is None:
        return None
    revenue, orders, avg_order_value = float(found[0]), found[1], float(found[2])
    cur.execute(HISTORY_SQL_TEMPLATE.format(table=table), (region, category, window_start, ZSCORE_HISTORY))
    zscore, is_anomalous = zscore_flag(revenue, [float(h) for (h,) in cur.fetchall()])
    cur.execute(SCORE_SQL_TEMPLATE.format(table=table),
                {"z": zscore, "a": is_anomalous, "w": window_start, "r": region, "c": category})
    if cur.rowcount == 0:
        return None  # already scored with these values (e.g. a replayed batch): no new version, no alert
    return {
        "window_start": window_start, "region": region, "category": category,
        "revenue": revenue, "orders": orders, "avg_order_value": avg_order_value,
        "revenue_zscore": zscore, "is_anomalous": is_anomalous,
    }


def delete_window(cur, table: str, key: tuple) -> None:
    cur.execute(DELETE_WINDOW_SQL_TEMPLATE.format(table=table), key)
    log.error("removed %s window %s: its total doesn't fit the column", table, key)


def score_windows(cur, table: str, keys: list[tuple]) -> list[dict]:
    return [row for row in (score_window(cur, table, k) for k in keys) if row]


def _salvaged(cur, what: str, step, *args) -> tuple:
    """Run one step in its own savepoint; if Postgres rejects its data, log it and skip just it.
    Returns (succeeded, result)."""
    cur.execute("SAVEPOINT item")
    try:
        result = step(cur, *args)
    except REJECTED as e:
        cur.execute("ROLLBACK TO SAVEPOINT item")
        log.error("skipping %s, which PostgreSQL rejects: %s", what, e)
        return False, None
    cur.execute("RELEASE SAVEPOINT item")
    return True, result


def _store(cur, raw_batch: list[dict], work: dict, salvage: bool) -> dict:
    """The body of a flush. With salvage=True every event, window and score gets its own savepoint."""
    scored = {}
    if salvage:
        for e in raw_batch:
            _salvaged(cur, f"event {e['transaction_id']}", write_raw_batch, [e])
    else:
        write_raw_batch(cur, raw_batch)
    for table, (tracker, touched, ended) in work.items():
        if salvage:
            failed = {key for key in touched
                      if not _salvaged(cur, f"{table} window {key}", recompute_windows, table, tracker.size, [key])[0]}
            # A window whose total Postgres can't store would keep a stale, wrong total: remove its row, so
            # nothing scores, alerts on or publishes it now or after a restart (logged by _salvaged).
            for key in failed:
                _salvaged(cur, f"removal of {table} window {key}", delete_window, table, key)
            rows = [_salvaged(cur, f"scoring of {table} window {key}", score_window, table, key)[1]
                    for key in ended if key not in failed]
            scored[table] = [r for r in rows if r]
        else:
            recompute_windows(cur, table, tracker.size, touched)
            scored[table] = score_windows(cur, table, ended)
    return scored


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

    If Postgres rejects some of the data, the transaction is retried item by item and only the
    rejected items are skipped (and logged); otherwise the same batch would fail on every restart.
    """
    work = {table: (t, *t.due(now)) for table, t in trackers.items()}
    try:
        with conn.cursor() as cur:
            scored = _store(cur, raw_batch, work, salvage=False)
        conn.commit()
    except REJECTED as e:
        conn.rollback()
        log.error("PostgreSQL rejected part of the batch (%s); retrying it item by item", e)
        with conn.cursor() as cur:
            scored = _store(cur, raw_batch, work, salvage=True)
        conn.commit()
    for tracker, touched, ended in work.values():
        tracker.done(touched, ended)
    commit_offsets(consumer)

    for table, rows in scored.items():
        for r in rows:
            if r["is_anomalous"]:
                log.warning(
                    "ANOMALY window=%s region=%s category=%s revenue=%.2f zscore=%s",
                    r["window_start"], r["region"], r["category"], r["revenue"], r["revenue_zscore"],
                )
        alerting.dispatch_alerts(rows, table_name=table)


def migrate(conn) -> None:
    """Apply MIGRATION_SQL if a column is missing. Checking the catalog first means a normal start takes
    no table lock (ALTER TABLE would, even with IF NOT EXISTS) and needs no ownership of the tables."""
    with conn.cursor() as cur:
        cur.execute(COLUMNS_PRESENT_SQL)
        if cur.fetchone()[0] < 4:
            cur.execute("SET LOCAL lock_timeout = '30s'")  # fail clearly rather than wait on a reader forever
            cur.execute(MIGRATION_SQL)
    conn.commit()


def load_unscored(conn, trackers: dict, now: datetime) -> None:
    """Queue recent windows that were never scored (they were still open when the consumer last
    stopped); the first flush scores the ones that have ended."""
    with conn.cursor() as cur:
        for table, tracker in trackers.items():
            cur.execute(UNSCORED_SQL_TEMPLATE.format(table=table), (now - UNSCORED_LOOKBACK,))
            tracker.unscored.update(tuple(row) for row in cur.fetchall())
    conn.rollback()  # read-only


def is_transient(exc: Exception) -> bool:
    """A deserialisation failure that says nothing about the message itself (the Schema Registry is
    down or erroring): the message must be replayed later, not skipped."""
    if isinstance(exc, requests.RequestException):
        return True
    # 404/422: this schema id doesn't exist or isn't usable -- about the message. Anything else (5xx,
    # timeouts, rate limits, auth) is about the registry, and skipping would lose valid events.
    return isinstance(exc, SchemaRegistryError) and exc.http_status_code not in (404, 422)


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

    migrate(conn)
    trackers = {f"sales_kpis_{name}": WindowTracker(size) for name, size in WINDOW_SIZES.items()}
    load_unscored(conn, trackers, datetime.now(timezone.utc))

    raw_batch: list[dict] = []
    last_flush = time.time()
    processed, invalid = 0, 0

    # SIGINT (Ctrl-C) and SIGTERM (docker stop) only ask the loop to stop. Raising KeyboardInterrupt
    # could drop a message poll() had just returned (its offset already stored) or cut a flush short.
    # A second signal means something is stuck (e.g. a Schema Registry that accepted the connection
    # but never answers): leave at once, without flushing or committing, so the batch is replayed.
    stop_requested: list[int] = []

    def request_stop(signum, frame):
        if stop_requested:
            raise KeyboardInterrupt
        stop_requested.append(signum)

    previous_handlers = {sig: signal.getsignal(sig) for sig in (signal.SIGINT, signal.SIGTERM)}
    for sig in previous_handlers:
        signal.signal(sig, request_stop)

    log.info(
        "consumer started: topic=%s group=%s schema_registry=%s",
        KAFKA_TOPIC, KAFKA_CONSUMER_GROUP, SCHEMA_REGISTRY_URL,
    )

    try:
        while not stop_requested:
            try:
                msg = consumer.poll(timeout=1.0)
            except (ValueDeserializationError, KeyDeserializationError) as e:
                if is_transient(e.exception):
                    raise  # exit without committing: the message is replayed once the registry is back
                # The message doesn't match the registered schema. Skip it (its offset is committed
                # with the next flush) rather than crashing on it forever.
                invalid += 1
                log.warning("dropping undecodable message: %s", e)
                continue
            except ConsumeError as e:
                log.error("kafka error: %s", e)
                continue

            if msg is not None:
                try:
                    event = validate_event(msg.value())  # already a dict, deserialized by AvroDeserializer
                    raw_batch.append(event)
                    for tracker in trackers.values():
                        tracker.add_event(event)
                    processed += 1
                except (ValidationError, ArithmeticError) as e:  # a number the event can't hold: skip it
                    invalid += 1
                    log.warning("dropping invalid event: %s", e)

            now = time.time()
            if now - last_flush >= FLUSH_INTERVAL_SECONDS:
                flush(conn, consumer, raw_batch, trackers, datetime.now(timezone.utc))
                raw_batch = []
                last_flush = now
                log.info("flush complete: processed=%d invalid=%d", processed, invalid)

        log.info("shutdown requested")
        # Store what is buffered. Windows still open keep their exact partial totals; the next
        # start scores them once they have ended (load_unscored).
        flush(conn, consumer, raw_batch, trackers, datetime.now(timezone.utc))
    finally:
        for sig, handler in previous_handlers.items():
            signal.signal(sig, handler)
        consumer.close()
        conn.close()
        log.info("consumer stopped: processed=%d invalid=%d", processed, invalid)


if __name__ == "__main__":
    try:
        run()
    except Exception:
        log.exception("consumer crashed")
        sys.exit(1)
