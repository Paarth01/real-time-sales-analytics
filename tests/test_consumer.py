from datetime import datetime, timedelta, timezone

import pytest
from consume_and_aggregate import (
    ValidationError,
    WindowAggregator,
    floor_to_window,
    validate_event,
)

VALID_RAW_EVENT = {
    "transaction_id": "11111111-1111-1111-1111-111111111111",
    "timestamp": "2026-07-15T10:00:30+00:00",
    "store_id": 3,
    "region": "West",
    "product_id": "OFF-PAPER-01",
    "category": "Office Supplies",
    "quantity": 2,
    "unit_price": 9.5,
    "payment_method": "credit_card",
}


def make_event(**overrides):
    e = dict(VALID_RAW_EVENT)
    e.update(overrides)
    return e


# ---------- validate_event ----------

def test_valid_event_passes_and_normalizes_types():
    event = validate_event(make_event())
    assert event["quantity"] == 2
    assert isinstance(event["unit_price"], float)
    assert event["ts"].tzinfo is not None


def test_missing_field_raises():
    bad = make_event()
    del bad["region"]
    with pytest.raises(ValidationError):
        validate_event(bad)


def test_wrong_type_raises():
    with pytest.raises(ValidationError):
        validate_event(make_event(quantity="two"))


def test_zero_quantity_raises():
    with pytest.raises(ValidationError):
        validate_event(make_event(quantity=0))


def test_negative_price_raises():
    with pytest.raises(ValidationError):
        validate_event(make_event(unit_price=-5.0))


def test_bad_timestamp_raises():
    with pytest.raises(ValidationError):
        validate_event(make_event(timestamp="not-a-date"))


def test_naive_timestamp_is_treated_as_utc():
    event = validate_event(make_event(timestamp="2026-07-15T10:00:30"))
    assert event["ts"].tzinfo is not None


# ---------- floor_to_window ----------

def test_floor_to_window_1min():
    ts = datetime(2026, 7, 15, 10, 4, 37, tzinfo=timezone.utc)
    floored = floor_to_window(ts, timedelta(minutes=1))
    assert floored == datetime(2026, 7, 15, 10, 4, 0, tzinfo=timezone.utc)


def test_floor_to_window_5min():
    ts = datetime(2026, 7, 15, 10, 7, 59, tzinfo=timezone.utc)
    floored = floor_to_window(ts, timedelta(minutes=5))
    assert floored == datetime(2026, 7, 15, 10, 5, 0, tzinfo=timezone.utc)


def test_floor_to_window_exact_boundary_is_stable():
    ts = datetime(2026, 7, 15, 10, 5, 0, tzinfo=timezone.utc)
    floored = floor_to_window(ts, timedelta(minutes=5))
    assert floored == ts


# ---------- WindowAggregator ----------

def _event(ts, region="West", category="Office Supplies", quantity=1, unit_price=10.0):
    return {
        "transaction_id": "x",
        "ts": ts,
        "store_id": 1,
        "region": region,
        "product_id": "p",
        "category": category,
        "quantity": quantity,
        "unit_price": unit_price,
        "payment_method": "cash",
        "is_anomaly": False,
    }


def test_aggregator_sums_revenue_and_orders_within_a_window():
    agg = WindowAggregator(timedelta(minutes=1))
    base = datetime(2026, 7, 15, 10, 0, 5, tzinfo=timezone.utc)
    agg.add_event(_event(base, quantity=2, unit_price=10.0))          # revenue 20
    agg.add_event(_event(base + timedelta(seconds=30), quantity=1, unit_price=5.0))  # revenue 5

    # Force-complete the window by asking as-of a time well past it.
    completed = agg.pop_completed_windows(base + timedelta(minutes=5))
    assert len(completed) == 1
    row = completed[0]
    assert row["orders"] == 2
    assert row["revenue"] == 25.0
    assert row["avg_order_value"] == 12.5


def test_aggregator_separates_by_region_and_category():
    agg = WindowAggregator(timedelta(minutes=1))
    base = datetime(2026, 7, 15, 10, 0, 5, tzinfo=timezone.utc)
    agg.add_event(_event(base, region="West", category="Technology", unit_price=100.0))
    agg.add_event(_event(base, region="East", category="Technology", unit_price=50.0))

    completed = agg.pop_completed_windows(base + timedelta(minutes=5))
    assert len(completed) == 2
    revenues = {(r["region"], r["category"]): r["revenue"] for r in completed}
    assert revenues[("West", "Technology")] == 100.0
    assert revenues[("East", "Technology")] == 50.0


def test_aggregator_does_not_flush_in_progress_window():
    agg = WindowAggregator(timedelta(minutes=1))
    base = datetime(2026, 7, 15, 10, 0, 5, tzinfo=timezone.utc)
    agg.add_event(_event(base))

    # "now" is still inside the same window -> nothing should be completed yet.
    completed = agg.pop_completed_windows(base + timedelta(seconds=10))
    assert completed == []


def test_aggregator_flags_anomalous_spike_via_zscore():
    agg = WindowAggregator(timedelta(minutes=1))
    start = datetime(2026, 7, 15, 10, 0, 0, tzinfo=timezone.utc)

    # Feed several "normal" windows (~10 revenue) followed by one large spike,
    # each window separated by a minute so they complete one at a time.
    normal_revenues = [10.0, 11.0, 9.0, 10.0, 10.0]
    for i, rev in enumerate(normal_revenues):
        ts = start + timedelta(minutes=i, seconds=5)
        agg.add_event(_event(ts, quantity=1, unit_price=rev))
        agg.pop_completed_windows(ts + timedelta(minutes=2))

    spike_ts = start + timedelta(minutes=len(normal_revenues), seconds=5)
    agg.add_event(_event(spike_ts, quantity=1, unit_price=500.0))
    completed = agg.pop_completed_windows(spike_ts + timedelta(minutes=2))

    assert len(completed) == 1
    assert completed[0]["is_anomalous"] is True
    assert completed[0]["revenue_zscore"] > 2.5
