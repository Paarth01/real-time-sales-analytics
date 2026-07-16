"""
Anomaly alerting: Slack webhook and/or email notifications when the
consumer's z-score aggregation flags a window as anomalous.

Both channels are independently optional -- nothing fires unless the
relevant env vars are set, so this is a no-op by default and safe to leave
enabled in an environment with no alerting configured (e.g. CI, local dev).

Cooldown: the anomaly injector in generate_events.py fires on ~3% of events
essentially at random, which for regions/categories with steady traffic can
mean several flagged windows in quick succession -- without a cooldown,
that's a flood of nearly-identical Slack messages/emails for what is, from
an on-call human's perspective, a single ongoing situation, not N separate
ones. ALERT_COOLDOWN_SECONDS suppresses repeat alerts for the same
(region, category) key within the window, without suppressing alerts for a
*different* key that spikes at the same time.

The cooldown key deliberately doesn't include the table name (1min vs
5min): the same underlying spike shows up in both the 1-minute and 5-minute
aggregation tables, flushed moments apart, and would otherwise page twice
for one event. With the default 300s cooldown (>= the 5-minute window
size), whichever table flushes first claims the alert and the other is
naturally suppressed.
"""

import logging
import os
import smtplib
import time
from email.mime.text import MIMEText

import requests

log = logging.getLogger("consumer.alerting")

SLACK_WEBHOOK_URL = os.environ.get("SLACK_WEBHOOK_URL", "")

ALERT_EMAIL_TO = os.environ.get("ALERT_EMAIL_TO", "")
ALERT_EMAIL_FROM = os.environ.get("ALERT_EMAIL_FROM", "")
SMTP_HOST = os.environ.get("SMTP_HOST", "")
SMTP_PORT = int(os.environ.get("SMTP_PORT", "587"))
SMTP_USER = os.environ.get("SMTP_USER", "")
SMTP_PASSWORD = os.environ.get("SMTP_PASSWORD", "")
SMTP_USE_TLS = os.environ.get("SMTP_USE_TLS", "true").lower() == "true"

ALERT_COOLDOWN_SECONDS = int(os.environ.get("ALERT_COOLDOWN_SECONDS", "300"))

# In-memory last-alerted timestamp per (region, category). Module-level and
# per-process, same tradeoff as the WindowAggregator's own state -- fine at
# this pipeline's single-consumer scale, would need a shared store (Redis,
# a Postgres table) behind multiple consumer replicas.
_last_alerted: dict[tuple, float] = {}


def slack_configured() -> bool:
    return bool(SLACK_WEBHOOK_URL)


def email_configured() -> bool:
    return bool(ALERT_EMAIL_TO and ALERT_EMAIL_FROM and SMTP_HOST)


def is_in_cooldown(key: tuple, now: float) -> bool:
    last = _last_alerted.get(key)
    return last is not None and (now - last) < ALERT_COOLDOWN_SECONDS


def mark_alerted(key: tuple, now: float) -> None:
    _last_alerted[key] = now


def format_alert_text(row: dict) -> str:
    """Human-readable one-window summary, shared by Slack and email."""
    return (
        f"Revenue anomaly detected\n"
        f"Window: {row['window_start']} ({row.get('table', 'sales_kpis_1min')})\n"
        f"Region: {row['region']}  |  Category: {row['category']}\n"
        f"Revenue: ${row['revenue']:,.2f}  (z-score: {row['revenue_zscore']})\n"
        f"Orders: {row['orders']}  |  AOV: ${row['avg_order_value']:,.2f}"
    )


def send_slack_alert(row: dict) -> bool:
    if not slack_configured():
        return False
    text = format_alert_text(row)
    try:
        resp = requests.post(SLACK_WEBHOOK_URL, json={"text": text}, timeout=10)
        resp.raise_for_status()
        return True
    except requests.RequestException as e:
        log.error("Slack alert failed: %s", e)
        return False


def send_email_alert(row: dict) -> bool:
    if not email_configured():
        return False
    subject = f"[Sales Anomaly] {row['region']} / {row['category']} — ${row['revenue']:,.2f}"
    body = format_alert_text(row)
    msg = MIMEText(body)
    msg["Subject"] = subject
    msg["From"] = ALERT_EMAIL_FROM
    msg["To"] = ALERT_EMAIL_TO

    try:
        with smtplib.SMTP(SMTP_HOST, SMTP_PORT, timeout=10) as server:
            if SMTP_USE_TLS:
                server.starttls()
            if SMTP_USER and SMTP_PASSWORD:
                server.login(SMTP_USER, SMTP_PASSWORD)
            server.sendmail(ALERT_EMAIL_FROM, [ALERT_EMAIL_TO], msg.as_string())
        return True
    except (smtplib.SMTPException, OSError) as e:
        log.error("email alert failed: %s", e)
        return False


def dispatch_alerts(rows: list[dict], table_name: str, now: float = None) -> int:
    """
    Send alerts for anomalous rows, respecting per-(region, category)
    cooldown. Returns the number of rows actually alerted on (post-cooldown
    filtering), regardless of whether any configured channel successfully
    delivered -- delivery failures are logged, not retried, so a downed
    Slack webhook doesn't block the consumer's main loop.
    """
    if not (slack_configured() or email_configured()):
        return 0

    now = now if now is not None else time.time()
    alerted = 0

    for row in rows:
        if not row.get("is_anomalous"):
            continue
        key = (row["region"], row["category"])
        if is_in_cooldown(key, now):
            continue

        enriched = dict(row, table=table_name)
        sent_slack = send_slack_alert(enriched)
        sent_email = send_email_alert(enriched)
        if sent_slack or sent_email:
            mark_alerted(key, now)
            alerted += 1
            log.warning(
                "alert dispatched: region=%s category=%s revenue=%.2f zscore=%s slack=%s email=%s",
                row["region"], row["category"], row["revenue"], row["revenue_zscore"],
                sent_slack, sent_email,
            )

    return alerted
