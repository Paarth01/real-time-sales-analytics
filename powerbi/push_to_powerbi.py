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
  python push_to_powerbi.py --once     # single poll-and-push, useful for testing/cron
"""

import argparse
import logging
import os
import sys
import time
from datetime import datetime, timedelta, timezone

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


def fetch_new_rows(conn, since: tuple) -> list[dict]:
    # Only windows that have ended and been scored: the consumer stores the current window with its
    # running totals and scores a window at its first flush after the window ends (every 15 s), so
    # 30 s after the end its row is final. Rows come in (window_start, region, category) order, and
    # `since` is the last row pushed, so LIMIT never skips or repeats a row.
    sql = """
        SELECT window_start, region, category, revenue, orders, avg_order_value, is_anomalous
        FROM sales_kpis_1min
        WHERE window_start + INTERVAL '1 minute' <= now() - INTERVAL '30 seconds'
          AND (window_start, region, category) > (%s, %s, %s)
        ORDER BY window_start, region, category
        LIMIT 500;
    """
    with conn.cursor(cursor_factory=psycopg2.extras.RealDictCursor) as cur:
        cur.execute(sql, since)
        return cur.fetchall()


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


def initial_cursor(now: datetime) -> tuple:
    """Start with the windows that became final during the last poll interval (a window is final 90 s
    after it starts: it ends after 1 min, and is scored within 30 s). For --once under cron, each run
    then pushes what became final since the previous run."""
    return (now - timedelta(seconds=90 + POLL_INTERVAL_SECONDS), "", "")


def run(once: bool):
    conn = connect_db()
    conn.autocommit = True  # each poll its own transaction, so now() moves on between polls
    since = initial_cursor(datetime.now(timezone.utc))

    while True:
        rows = fetch_new_rows(conn, since)
        if rows:
            push_rows(rows)
            last = rows[-1]
            since = (last["window_start"], last["region"], last["category"])
        if once:
            break
        time.sleep(POLL_INTERVAL_SECONDS)

    conn.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--once", action="store_true", help="single poll-and-push instead of looping")
    args = parser.parse_args()
    try:
        run(once=args.once)
    except Exception:
        log.exception("push_to_powerbi crashed")
        sys.exit(1)
