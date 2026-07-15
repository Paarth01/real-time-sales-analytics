"""
End-to-end smoke test for the running docker-compose stack.

Run this AFTER `docker-compose up --build` (give it ~30-60s to warm up first
run, since Postgres has to init and Kafka has to elect a leader). It doesn't
spin anything up itself -- it just verifies the pipeline is actually flowing
data end to end, which `docker-compose up` succeeding doesn't guarantee on
its own (e.g. the consumer could be crash-looping on a bad env var while
Docker still reports "healthy").

Checks, in order:
  1. Postgres is reachable and the expected tables exist.
  2. raw_sales row count is increasing over a short observation window
     (proves producer -> Kafka -> consumer -> Postgres is live).
  3. sales_kpis_1min has at least one row with a window_start in the recent
     past (proves the windowed aggregation + upsert path works, not just
     raw persistence).
  4. Every row in sales_kpis_1min has orders > 0 and revenue >= 0 (sanity
     check on aggregation correctness, not just "a row exists").

Exits 0 if all checks pass, 1 otherwise, with a plain-English summary --
suitable for a CI job or a pre-demo sanity check before you screen-share.

Usage:
    python scripts/smoke_test.py
    python scripts/smoke_test.py --host localhost --port 5432 --timeout 90
"""

import argparse
import sys
import time

import psycopg2

CHECK_MARK = "\u2713"
CROSS_MARK = "\u2717"


def connect(host, port, dbname, user, password):
    return psycopg2.connect(host=host, port=port, dbname=dbname, user=user, password=password)


def check_tables_exist(conn) -> bool:
    expected = {"raw_sales", "sales_kpis_1min", "sales_kpis_5min"}
    with conn.cursor() as cur:
        cur.execute("""
            SELECT table_name FROM information_schema.tables
            WHERE table_schema = 'public' AND table_name = ANY(%s);
        """, (list(expected),))
        found = {row[0] for row in cur.fetchall()}
    missing = expected - found
    if missing:
        print(f"  {CROSS_MARK} missing tables: {missing}")
        return False
    print(f"  {CHECK_MARK} all expected tables present: {sorted(expected)}")
    return True


def check_raw_sales_growing(conn, observe_seconds: int) -> bool:
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw_sales;")
        before = cur.fetchone()[0]
    print(f"  raw_sales count = {before}, waiting {observe_seconds}s to observe growth...")
    time.sleep(observe_seconds)
    with conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM raw_sales;")
        after = cur.fetchone()[0]
    if after > before:
        print(f"  {CHECK_MARK} raw_sales grew: {before} -> {after} (+{after - before})")
        return True
    print(f"  {CROSS_MARK} raw_sales did not grow: stayed at {before}. "
          f"Check `docker-compose logs producer consumer`.")
    return False


def check_kpis_populated(conn) -> bool:
    with conn.cursor() as cur:
        cur.execute("""
            SELECT count(*), min(orders), min(revenue)
            FROM sales_kpis_1min
            WHERE window_start > now() - INTERVAL '10 minutes';
        """)
        row_count, min_orders, min_revenue = cur.fetchone()
    if row_count == 0:
        print(f"  {CROSS_MARK} no sales_kpis_1min rows in the last 10 minutes. "
              f"Windows flush every ~15s but only once fully elapsed -- "
              f"give it another minute and rerun, or check consumer logs.")
        return False
    if min_orders is not None and min_orders <= 0:
        print(f"  {CROSS_MARK} found a window with orders <= 0, aggregation bug")
        return False
    if min_revenue is not None and min_revenue < 0:
        print(f"  {CROSS_MARK} found a window with negative revenue, aggregation bug")
        return False
    print(f"  {CHECK_MARK} sales_kpis_1min has {row_count} recent window(s), "
          f"all with valid orders/revenue")
    return True


def run(args) -> bool:
    print("Connecting to Postgres...")
    try:
        conn = connect(args.host, args.port, args.dbname, args.user, args.password)
    except psycopg2.OperationalError as e:
        print(f"{CROSS_MARK} could not connect to Postgres at {args.host}:{args.port} -- {e}")
        return False
    print(f"  {CHECK_MARK} connected\n")

    results = []

    print("[1/3] Checking expected tables exist...")
    results.append(check_tables_exist(conn))
    print()

    print(f"[2/3] Checking raw_sales is growing (observing for {args.timeout}s)...")
    results.append(check_raw_sales_growing(conn, args.timeout))
    print()

    print("[3/3] Checking sales_kpis_1min is populated with valid data...")
    results.append(check_kpis_populated(conn))
    print()

    conn.close()

    passed = sum(results)
    total = len(results)
    print("=" * 50)
    if all(results):
        print(f"{CHECK_MARK} ALL CHECKS PASSED ({passed}/{total}) -- pipeline is flowing end to end.")
    else:
        print(f"{CROSS_MARK} {total - passed}/{total} CHECK(S) FAILED -- see above for details.")
    print("=" * 50)

    return all(results)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="localhost")
    parser.add_argument("--port", default="5432")
    parser.add_argument("--dbname", default="sales_analytics")
    parser.add_argument("--user", default="sales")
    parser.add_argument("--password", default="sales_dev_password")
    parser.add_argument("--timeout", type=int, default=20,
                         help="seconds to observe raw_sales growth (default: 20)")
    args = parser.parse_args()

    ok = run(args)
    sys.exit(0 if ok else 1)
