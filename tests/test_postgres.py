"""
Window and offset semantics against a real Postgres. Skipped unless TEST_DATABASE_URL is set
(CI provides one; locally e.g. postgresql://sales:sales_dev_password@localhost:5432/sales_analytics).
Each test gets its own schema built from db/init.sql.
"""
import os
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import psycopg2
import pytest
from consume_and_aggregate import WINDOW_SIZES, WindowTracker, flush

DSN = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DSN, reason="set TEST_DATABASE_URL to run the Postgres tests")
INIT_SQL = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "db", "init.sql")
W = datetime(2026, 7, 15, 10, 0, tzinfo=timezone.utc)


@pytest.fixture
def schema():
    name = f"t_{uuid.uuid4().hex[:12]}"
    conn = psycopg2.connect(DSN)
    with conn.cursor() as cur:
        cur.execute(f"CREATE SCHEMA {name}; SET search_path TO {name};")
        with open(INIT_SQL, encoding="utf-8") as f:
            cur.execute(f.read())
    conn.commit()
    yield name
    with conn.cursor() as cur:
        cur.execute(f"DROP SCHEMA {name} CASCADE")
    conn.commit()
    conn.close()


def connect(schema):
    return psycopg2.connect(DSN, options=f"-c search_path={schema}")


@pytest.fixture
def conn(schema):
    c = connect(schema)
    yield c
    c.close()  # before the schema is dropped: an open transaction would block DROP SCHEMA


class FakeConsumer:
    def __init__(self, on_commit=None):
        self.commits, self.on_commit = 0, on_commit

    def commit(self, asynchronous=True):
        if self.on_commit:
            self.on_commit()
        self.commits += 1


def trackers():
    return {f"sales_kpis_{n}": WindowTracker(size) for n, size in WINDOW_SIZES.items()}


def ev(seconds, price, tid=None, region="West", category="Technology"):
    return {"transaction_id": tid or str(uuid.uuid4()), "ts": W + timedelta(seconds=seconds), "store_id": 1,
            "region": region, "product_id": "p", "category": category, "quantity": 1, "unit_price": price,
            "payment_method": "cash", "is_anomaly": False}


def run_batch(conn, events, ts, now, consumer=None):
    for e in events:
        for t in ts.values():
            t.add_event(e)
    flush(conn, consumer or FakeConsumer(), events, ts, now)


def window(conn, table="sales_kpis_1min", start=W, region="West", category="Technology"):
    with conn.cursor() as cur:
        cur.execute(f"SELECT revenue, orders, avg_order_value, revenue_zscore, is_anomalous FROM {table} "
                    "WHERE window_start = %s AND region = %s AND category = %s", (start, region, category))
        return cur.fetchone()


def test_a_late_event_adds_to_a_flushed_window(conn):
    ts = trackers()
    run_batch(conn, [ev(5, 100.0), ev(20, 100.0)], ts, W + timedelta(minutes=2))
    run_batch(conn, [ev(40, 5.0)], ts, W + timedelta(minutes=3))  # arrives after the window was flushed
    assert window(conn)[:3] == (205, 3, Decimal("68.33"))  # was 5.00 / 1: the late event replaced it
    assert window(conn, "sales_kpis_5min")[:2] == (205, 3)


def test_a_replayed_batch_changes_nothing(conn):
    batch = [ev(5, 100.0, tid=str(uuid.uuid4())), ev(20, 50.0, tid=str(uuid.uuid4()))]
    run_batch(conn, batch, trackers(), W + timedelta(minutes=2))
    run_batch(conn, batch, trackers(), W + timedelta(minutes=2))  # after a crash before the offset commit
    assert window(conn)[:2] == (150, 2)
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw_sales")
        assert cur.fetchone()[0] == 2


def test_an_open_window_survives_a_restart(conn):
    run_batch(conn, [ev(5, 100.0)], trackers(), W + timedelta(seconds=30))  # window still open; offsets committed
    run_batch(conn, [ev(50, 20.0)], trackers(), W + timedelta(minutes=2))   # a new process, after a crash
    assert window(conn)[:2] == (120, 2)  # in-memory window state used to lose the first 100.00


def test_offsets_are_committed_only_once_the_rows_are_durable(conn, schema):
    seen = []

    def check_from_another_connection():
        other = connect(schema)
        with other.cursor() as cur:
            cur.execute("SELECT COUNT(*) FROM raw_sales")
            seen.append((cur.fetchone()[0], window(other)[:2]))
        other.close()

    consumer = FakeConsumer(check_from_another_connection)
    run_batch(conn, [ev(5, 100.0), ev(10, 1.0)], trackers(), W + timedelta(minutes=2), consumer)
    assert consumer.commits == 1
    assert seen == [(2, (101, 2))]


def test_scoring_uses_history_from_the_table_across_restarts(conn):
    for minute, revenue in enumerate([10.0, 11.0, 9.0, 10.0, 10.0]):
        run_batch(conn, [ev(minute * 60 + 5, revenue)], trackers(), W + timedelta(minutes=minute + 1))
    spike_start = W + timedelta(minutes=5)
    run_batch(conn, [ev(5 * 60 + 5, 500.0)], trackers(), W + timedelta(minutes=6))  # a fresh process
    revenue, orders, _, zscore, anomalous = window(conn, start=spike_start)
    assert (revenue, orders, anomalous) == (500, 1, True)
    assert zscore > 2.5
    assert window(conn, start=W + timedelta(minutes=4))[4] is False


def test_open_windows_are_stored_but_not_scored(conn):
    run_batch(conn, [ev(5, 100.0)], trackers(), W + timedelta(seconds=30))
    assert window(conn) == (100, 1, 100, None, False)
