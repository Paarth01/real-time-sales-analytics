"""
Push new sales_kpis_1min rows to a Power BI Streaming Dataset via REST API.

This is the "Option B" extension from the build brief -- Option A (DirectQuery
/ scheduled refresh straight against Postgres) is the primary, implemented
path and needs no code; see the README's Power BI section. This script is for
a genuinely live-updating tile without any manual refresh.

Setup (one-time, in Power BI):
  1. In a Power BI workspace, create a new Streaming Dataset:
     Workspace -> + New -> Streaming dataset -> API.
  2. Define the schema to match PUSH_ROW_SCHEMA below (window_start: DateTime,
     region: Text, category: Text, revenue: Number, orders: Number,
     avg_order_value: Number, is_anomalous: Text).
  3. Turn ON "Historic data analysis" if you want to build visuals against
     accumulated pushed rows (not just the live tile).
  4. Copy the dataset's "Push URL" and set it as POWERBI_PUSH_URL below --
     this is the simplest path and needs no Azure AD app registration.

  Alternative: if you'd rather manage/create the dataset programmatically
  instead of clicking through the UI, register an Azure AD app with the
  Power BI Service API permissions (Dataset.ReadWrite.All), grant it access
  to the target workspace, and set AZURE_TENANT_ID / AZURE_CLIENT_ID /
  AZURE_CLIENT_SECRET / POWERBI_GROUP_ID / POWERBI_DATASET_ID instead of
  POWERBI_PUSH_URL -- get_access_token() below handles that flow.

Usage:
  python push_to_powerbi.py            # polls sales_kpis_1min continuously
  python push_to_powerbi.py --once     # push everything pending once, useful for testing/cron
"""

import argparse
import logging
import os
import sys
import time

import psycopg2
import psycopg2.extras
import requests

logging.basicConfig(level=logging.INFO, format="%(asctime)s powerbi-push %(levelname)s %(message)s")
log = logging.getLogger("powerbi-push")

POSTGRES_HOST = os.environ.get("POSTGRES_HOST", "localhost")
POSTGRES_PORT = os.environ.get("POSTGRES_PORT", "5432")
POSTGRES_DB = os.environ.get("POSTGRES_DB", "sales_analytics")
POSTGRES_USER = os.environ.get("POSTGRES_USER", "sales")
POSTGRES_PASSWORD = os.environ.get("POSTGRES_PASSWORD", "sales_dev_password")

POWERBI_PUSH_URL = os.environ.get("POWERBI_PUSH_URL", "")

AZURE_TENANT_ID = os.environ.get("AZURE_TENANT_ID", "")
AZURE_CLIENT_ID = os.environ.get("AZURE_CLIENT_ID", "")
AZURE_CLIENT_SECRET = os.environ.get("AZURE_CLIENT_SECRET", "")
POWERBI_GROUP_ID = os.environ.get("POWERBI_GROUP_ID", "")
POWERBI_DATASET_ID = os.environ.get("POWERBI_DATASET_ID", "")

POLL_INTERVAL_SECONDS = 30
PUSH_ROW_SCHEMA = ["window_start", "region", "category", "revenue", "orders", "avg_order_value", "is_anomalous"]


def get_access_token() -> str:
    """OAuth2 client-credentials flow against Azure AD for the REST-managed dataset path."""
    url = f"https://login.microsoftonline.com/{AZURE_TENANT_ID}/oauth2/v2.0/token"
    resp = requests.post(url, data={
        "grant_type": "client_credentials",
        "client_id": AZURE_CLIENT_ID,
        "client_secret": AZURE_CLIENT_SECRET,
        "scope": "https://analysis.windows.net/powerbi/api/.default",
    })
    resp.raise_for_status()
    return resp.json()["access_token"]


def resolve_push_url() -> str:
    if POWERBI_PUSH_URL:
        return POWERBI_PUSH_URL
    if not (POWERBI_GROUP_ID and POWERBI_DATASET_ID):
        raise RuntimeError(
            "no push target configured: set POWERBI_PUSH_URL, or all of "
            "AZURE_TENANT_ID/AZURE_CLIENT_ID/AZURE_CLIENT_SECRET/POWERBI_GROUP_ID/POWERBI_DATASET_ID"
        )
    # REST-managed dataset path builds a standard push URL and auths per-request instead.
    return (
        f"https://api.powerbi.com/v1.0/myorg/groups/{POWERBI_GROUP_ID}"
        f"/datasets/{POWERBI_DATASET_ID}/rows"
    )


def connect_db():
    return psycopg2.connect(
        host=POSTGRES_HOST, port=POSTGRES_PORT, dbname=POSTGRES_DB,
        user=POSTGRES_USER, password=POSTGRES_PASSWORD,
    )


BATCH = 500

# Delivery state lives in the table (db/migrations/001_kpi_delivery_state.sql): the consumer sets
# scored_at when it scores a window, and a row is pushed once per scored version (pushed_at =
# scored_at). So an open or never-scored window is never pushed, a late window that appears behind
# rows already pushed is still found, a re-scored window (a late event changed it) is pushed again
# as a correction, and separate --once runs or restarts don't push the same version twice.
PENDING_SQL = """
    SELECT window_start, region, category, revenue, orders, avg_order_value, is_anomalous, scored_at
    FROM sales_kpis_1min
    WHERE scored_at IS NOT NULL AND pushed_at IS DISTINCT FROM scored_at
    ORDER BY window_start, region, category
    LIMIT %s;
"""

MARK_PUSHED_SQL = """
    UPDATE sales_kpis_1min AS k SET pushed_at = v.scored_at
    FROM (VALUES %s) AS v (window_start, region, category, scored_at)
    WHERE k.window_start = v.window_start AND k.region = v.region AND k.category = v.category;
"""


def fetch_pending_rows(conn) -> list[dict]:
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(PENDING_SQL, (BATCH,))
        return cur.fetchall()


def mark_pushed(conn, rows: list[dict]) -> None:
    """Record the version each row was pushed at. If the consumer re-scored a row meanwhile, its
    scored_at is newer than this, so it stays pending and the corrected values go out next poll."""
    values = [(r["window_start"], r["region"], r["category"], r["scored_at"]) for r in rows]
    with conn.cursor() as cur:
        psycopg2.extras.execute_values(cur, MARK_PUSHED_SQL, values,
                                       template="(%s::timestamptz, %s, %s, %s::timestamptz)")
    conn.commit()


def push_rows(rows: list[dict]) -> None:
    if not rows:
        return
    url = resolve_push_url()
    headers = {"Content-Type": "application/json"}
    if not POWERBI_PUSH_URL:
        headers["Authorization"] = f"Bearer {get_access_token()}"

    payload = {
        "rows": [
            {
                "window_start": r["window_start"].isoformat(),
                "region": r["region"],
                "category": r["category"],
                "revenue": float(r["revenue"]),
                "orders": int(r["orders"]),
                "avg_order_value": float(r["avg_order_value"]),
                "is_anomalous": "true" if r["is_anomalous"] else "false",
            }
            for r in rows
        ]
    }
    resp = requests.post(url, headers=headers, json=payload, timeout=15)
    resp.raise_for_status()
    log.info("pushed %d rows to Power BI streaming dataset", len(rows))


LOCK_KEY = 728_401_337  # pg_try_advisory_lock key: one pusher at a time


def run(once: bool):
    """Push every pending row (draining pages of BATCH), then, unless --once, poll again. A push that
    fails is not marked: --once exits with the error (so cron reports it), and continuous mode logs
    it and retries on the next poll. Delivery is at-least-once (a crash between a push and its mark
    sends those rows again)."""
    conn = connect_db()
    # Autocommit: each poll ends its transaction, so an idle pusher holds no locks or snapshot (the
    # consumer's startup migration, and every reader queued behind it, would otherwise wait on it).
    conn.autocommit = True
    with conn.cursor() as cur:
        cur.execute("SELECT pg_try_advisory_lock(%s)", (LOCK_KEY,))
        if not cur.fetchone()[0]:
            log.warning("another push_to_powerbi is running; exiting so rows aren't pushed twice")
            conn.close()
            return
    while True:
        rows = fetch_pending_rows(conn)
        if rows:
            try:
                push_rows(rows)
            except requests.RequestException as e:
                if once:
                    raise
                log.error("push failed, retrying on the next poll: %s", e)
                rows = []
            else:
                mark_pushed(conn, rows)
        if len(rows) == BATCH:
            continue  # more pending: drain before waiting
        if once:
            break
        time.sleep(POLL_INTERVAL_SECONDS)

    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="push everything pending once instead of looping")
    args = parser.parse_args()
    try:
        run(once=args.once)
    except Exception:
        log.exception("push_to_powerbi crashed")
        sys.exit(1)
