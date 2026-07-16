from unittest.mock import patch

import alerting


def make_row(region="West", category="Technology", revenue=5000.0, zscore=3.2, is_anomalous=True):
    return {
        "window_start": "2026-07-15T10:00:00+00:00",
        "region": region,
        "category": category,
        "revenue": revenue,
        "orders": 12,
        "avg_order_value": 416.67,
        "revenue_zscore": zscore,
        "is_anomalous": is_anomalous,
    }


def setup_function(_):
    # Each test gets a clean cooldown state and no channels configured
    # unless it explicitly patches them in.
    alerting._last_alerted.clear()
    alerting.SLACK_WEBHOOK_URL = ""
    alerting.ALERT_EMAIL_TO = ""
    alerting.ALERT_EMAIL_FROM = ""
    alerting.SMTP_HOST = ""


# ---------- configuration checks ----------

def test_slack_not_configured_by_default():
    assert alerting.slack_configured() is False


def test_slack_configured_when_webhook_set():
    alerting.SLACK_WEBHOOK_URL = "https://hooks.slack.com/services/x"
    assert alerting.slack_configured() is True


def test_email_requires_all_three_fields():
    alerting.ALERT_EMAIL_TO = "a@example.com"
    alerting.ALERT_EMAIL_FROM = "b@example.com"
    assert alerting.email_configured() is False  # SMTP_HOST still unset
    alerting.SMTP_HOST = "smtp.example.com"
    assert alerting.email_configured() is True


# ---------- cooldown ----------

def test_no_cooldown_on_first_alert():
    assert alerting.is_in_cooldown(("West", "Technology"), now=1000.0) is False


def test_cooldown_blocks_repeat_within_window():
    key = ("West", "Technology")
    alerting.mark_alerted(key, now=1000.0)
    assert alerting.is_in_cooldown(key, now=1000.0 + 60) is True  # 60s < default 300s cooldown


def test_cooldown_expires_after_window():
    key = ("West", "Technology")
    alerting.mark_alerted(key, now=1000.0)
    assert alerting.is_in_cooldown(key, now=1000.0 + alerting.ALERT_COOLDOWN_SECONDS + 1) is False


def test_cooldown_is_per_key_not_global():
    alerting.mark_alerted(("West", "Technology"), now=1000.0)
    assert alerting.is_in_cooldown(("East", "Technology"), now=1000.0 + 1) is False


# ---------- message formatting ----------

def test_format_alert_text_includes_key_fields():
    row = make_row(region="South", category="Furniture", revenue=12345.67, zscore=4.1)
    row["table"] = "sales_kpis_1min"
    text = alerting.format_alert_text(row)
    assert "South" in text
    assert "Furniture" in text
    assert "12,345.67" in text
    assert "4.1" in text


# ---------- dispatch ----------

def test_dispatch_does_nothing_when_no_channel_configured():
    rows = [make_row()]
    result = alerting.dispatch_alerts(rows, table_name="sales_kpis_1min")
    assert result == 0


@patch("alerting.requests.post")
def test_dispatch_sends_slack_when_configured_and_anomalous(mock_post):
    alerting.SLACK_WEBHOOK_URL = "https://hooks.slack.com/services/x"
    mock_post.return_value.raise_for_status.return_value = None

    rows = [make_row(is_anomalous=True)]
    result = alerting.dispatch_alerts(rows, table_name="sales_kpis_1min", now=1000.0)

    assert result == 1
    mock_post.assert_called_once()


@patch("alerting.requests.post")
def test_dispatch_skips_non_anomalous_rows(mock_post):
    alerting.SLACK_WEBHOOK_URL = "https://hooks.slack.com/services/x"
    rows = [make_row(is_anomalous=False)]
    result = alerting.dispatch_alerts(rows, table_name="sales_kpis_1min", now=1000.0)

    assert result == 0
    mock_post.assert_not_called()


@patch("alerting.requests.post")
def test_dispatch_respects_cooldown_across_calls(mock_post):
    alerting.SLACK_WEBHOOK_URL = "https://hooks.slack.com/services/x"
    mock_post.return_value.raise_for_status.return_value = None

    rows = [make_row(region="West", category="Technology")]
    first = alerting.dispatch_alerts(rows, table_name="sales_kpis_1min", now=1000.0)
    second = alerting.dispatch_alerts(rows, table_name="sales_kpis_5min", now=1000.0 + 30)

    assert first == 1
    assert second == 0  # suppressed by cooldown, simulating the 1min/5min double-flush case
    mock_post.assert_called_once()


@patch("alerting.requests.post")
def test_dispatch_does_not_raise_on_slack_failure(mock_post):
    import requests as requests_module
    alerting.SLACK_WEBHOOK_URL = "https://hooks.slack.com/services/x"
    mock_post.side_effect = requests_module.RequestException("network down")

    rows = [make_row()]
    # Should not raise -- a downed webhook must not crash the consumer loop.
    result = alerting.dispatch_alerts(rows, table_name="sales_kpis_1min", now=1000.0)
    assert result == 0
