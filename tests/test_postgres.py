"""
Window and offset semantics against a real Postgres. Skipped unless TEST_DATABASE_URL is set
(CI provides one; locally e.g. postgresql://sales:sales_dev_password@localhost:5432/sales_analytics).
Each test gets its own schema built from db/init.sql.
"""
import os
import uuid
from datetime import datetime, timedelta, timezone
from decimal import Decimal

import alerting
import psycopg2
import pytest
from consume_and_aggregate import WINDOW_SIZES, WindowTracker, flush, load_unscored

DSN = os.environ.get("TEST_DATABASE_URL")
pytestmark = pytest.mark.skipif(not DSN, reason="set TEST_DATABASE_URL to run the Postgres tests")
ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
INIT_SQL = os.path.join(ROOT, "db", "init.sql")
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
        cur.execute("SET lock_timeout = '10s'")  # a connection a test left open fails the test, not hangs it
        cur.execute(f"DROP SCHEMA {name} CASCADE")
    conn.commit()
    conn.close()


@pytest.fixture(autouse=True)
def no_alerts(monkeypatch):
    monkeypatch.setattr(alerting, "dispatch_alerts", lambda rows, table_name: 0)  # never page from a test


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


def ev(seconds, price, tid=None, region="West", category="Technology", quantity=1):
    return {"transaction_id": tid or str(uuid.uuid4()), "ts": W + timedelta(seconds=seconds), "store_id": 1,
            "region": region, "product_id": "p", "category": category, "quantity": quantity,
            "unit_price": price, "payment_method": "cash", "is_anomaly": False}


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
        try:
            with other.cursor() as cur:
                cur.execute("SELECT COUNT(*) FROM raw_sales")
                seen.append((cur.fetchone()[0], window(other)))
        finally:
            other.close()

    consumer = FakeConsumer(check_from_another_connection)
    run_batch(conn, [ev(5, 100.0), ev(10, 1.0)], trackers(), W + timedelta(minutes=2), consumer)
    assert consumer.commits == 1
    assert len(seen) == 1 and seen[0][0] == 2 and seen[0][1] is not None and seen[0][1][:2] == (101, 2)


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


def test_windows_keep_series_quantities_and_boundaries_apart(conn):
    run_batch(conn, [
        ev(0, 10.0, quantity=3),                      # 30, at the window's first instant
        ev(59.999, 5.0, quantity=2),                  # 10, at its last
        ev(60, 7.0),                                  # the next window
        ev(5, 4.0, region="East"),                    # another region
        ev(5, 2.0, category="Furniture"),             # another category
    ], trackers(), W + timedelta(minutes=10))
    assert window(conn)[:3] == (40, 2, Decimal("20.00"))
    assert window(conn, start=W + timedelta(minutes=1))[:2] == (7, 1)
    assert window(conn, region="East")[:2] == (4, 1)
    assert window(conn, category="Furniture")[:2] == (2, 1)
    assert window(conn, "sales_kpis_5min")[:2] == (47, 3)


def test_a_rejected_window_is_skipped_not_retried_forever(conn):
    # 101 events of the largest valid revenue overflow the window's NUMERIC(14, 2) total
    big = [ev(i % 50, 99_999_999.0, quantity=100) for i in range(101)]
    other = ev(5, 3.0, region="East")
    consumer = FakeConsumer()
    run_batch(conn, big + [other], trackers(), W + timedelta(minutes=10), consumer)
    assert consumer.commits == 1          # the batch is done, not replayed on every restart
    assert window(conn) is None           # only the window Postgres rejects is skipped (and logged)
    assert window(conn, region="East")[:2] == (3, 1)
    with conn.cursor() as cur:
        cur.execute("SELECT COUNT(*) FROM raw_sales")
        assert cur.fetchone()[0] == 102   # every raw row is kept


def test_a_huge_zscore_is_stored_clamped(conn):
    for minute, revenue in enumerate([10.0, 11.0, 9.0]):
        run_batch(conn, [ev(minute * 60 + 5, revenue)], trackers(), W + timedelta(minutes=minute + 1))
    run_batch(conn, [ev(3 * 60 + 5, 99_999_999.0, quantity=100)], trackers(), W + timedelta(minutes=4))
    assert window(conn, start=W + timedelta(minutes=3))[3:] == (Decimal("9999.9999"), True)


def test_windows_open_at_shutdown_are_scored_after_a_restart(conn):
    for minute, revenue in enumerate([10.0, 11.0, 9.0, 10.0]):
        run_batch(conn, [ev(minute * 60 + 5, revenue)], trackers(), W + timedelta(minutes=minute + 1))
    run_batch(conn, [ev(4 * 60 + 5, 500.0)], trackers(), W + timedelta(minutes=4, seconds=30))  # still open
    restarted = trackers()
    load_unscored(conn, restarted, W + timedelta(minutes=6))
    flush(conn, FakeConsumer(), [], restarted, W + timedelta(minutes=6))
    assert window(conn, start=W + timedelta(minutes=4))[4] is True  # was never scored


def test_the_largest_valid_values_are_stored(conn):
    run_batch(conn, [ev(5, 99_999_999.99, quantity=100)], trackers(), W + timedelta(minutes=2))
    assert window(conn)[:2] == (Decimal("9999999999.00"), 1)


def test_a_window_whose_recompute_is_rejected_is_not_scored_on_its_old_total(conn, monkeypatch):
    scored = []
    monkeypatch.setattr(alerting, "dispatch_alerts", lambda rows, table_name: scored.extend(rows))
    run_batch(conn, [ev(5, 100.0)], trackers(), W + timedelta(seconds=30))  # stored open: 100.00
    big = [ev(i % 50, 99_999_999.0, quantity=100) for i in range(101)]     # the total overflows
    run_batch(conn, big, trackers(), W + timedelta(minutes=2))
    assert window(conn)[:2] == (100, 1)                                # the rejected recompute kept 100.00 ...
    assert not [r for r in scored if r["window_start"] == W and r["region"] == "West"]  # ... and isn't scored


def test_windows_scored_without_a_zscore_are_not_queued_again(conn):
    run_batch(conn, [ev(5, 10.0)], trackers(), W + timedelta(minutes=10))  # both ended; z-score None (no history)
    restarted = trackers()
    load_unscored(conn, restarted, W + timedelta(minutes=11))
    assert all(not t.unscored for t in restarted.values())  # was re-queued on every restart


def test_the_consumer_adds_the_delivery_columns_to_an_older_database(conn):
    from consume_and_aggregate import migrate
    with conn.cursor() as cur:
        for table in ("sales_kpis_1min", "sales_kpis_5min"):
            cur.execute(f"ALTER TABLE {table} DROP COLUMN scored_at, DROP COLUMN pushed_at")
    conn.commit()
    migrate(conn)
    migrate(conn)  # idempotent
    run_batch(conn, [ev(5, 10.0)], trackers(), W + timedelta(minutes=2))
    with conn.cursor() as cur:
        cur.execute("SELECT scored_at IS NOT NULL, pushed_at FROM sales_kpis_1min")
        assert cur.fetchone() == (True, None)


@pytest.fixture
def power_bi(conn, monkeypatch):
    """push_to_powerbi.run(once=True) against this schema; returns a function that runs it and
    gives back the (window minute, region, revenue) rows it pushed."""
    import sys
    sys.path.insert(0, os.path.join(ROOT, "powerbi"))
    import push_to_powerbi as pb

    pushed = []
    schema_name = conn.get_dsn_parameters()["options"].split("=")[-1]
    monkeypatch.setattr(pb, "connect_db", lambda: connect(schema_name))
    monkeypatch.setattr(pb, "push_rows", lambda rows: pushed.extend(
        (r["window_start"].astimezone(timezone.utc).strftime("%H:%M"), r["region"], float(r["revenue"]))
        for r in rows))

    def once():
        pushed.clear()
        pb.run(once=True)
        return list(pushed)
    return once


def test_power_bi_pushes_only_scored_windows_and_each_version_once(conn, power_bi):
    run_batch(conn, [ev(5, 10.0)], trackers(), W + timedelta(seconds=30))  # open: stored, not scored
    assert power_bi() == []                     # an unscored window was pushed once it was old enough
    run_batch(conn, [], {**trackers()}, W + timedelta(minutes=2))  # nothing new: still unscored
    restarted = trackers()
    load_unscored(conn, restarted, W + timedelta(minutes=2))
    flush(conn, FakeConsumer(), [], restarted, W + timedelta(minutes=2))  # scored now
    assert power_bi() == [("10:00", "West", 10.0)]
    assert power_bi() == []                     # a second --once run used to push it again


def test_power_bi_pushes_late_windows_and_corrections(conn, power_bi):
    ts = trackers()
    run_batch(conn, [ev(5, 10.0, region="West")], ts, W + timedelta(minutes=2))
    assert power_bi() == [("10:00", "West", 10.0)]
    run_batch(conn, [ev(5, 4.0, region="East")], ts, W + timedelta(minutes=3))  # late, sorts before West
    run_batch(conn, [ev(30, 5.0, region="West")], ts, W + timedelta(minutes=3))  # late: West is now 15.00
    assert sorted(power_bi()) == [("10:00", "East", 4.0), ("10:00", "West", 15.0)]  # East was never pushed
