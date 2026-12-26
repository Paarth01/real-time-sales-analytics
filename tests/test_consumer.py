from datetime import datetime, timedelta, timezone

import consume_and_aggregate as consumer_module
import pytest
from consume_and_aggregate import (
    ValidationError,
    WindowTracker,
    floor_to_window,
    validate_event,
    zscore_flag,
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


# ---------- WindowTracker ----------

def _event(ts, region="West", category="Office Supplies"):
    return {"ts": ts, "region": region, "category": category}


BASE = datetime(2026, 7, 15, 10, 0, 5, tzinfo=timezone.utc)
W = datetime(2026, 7, 15, 10, 0, tzinfo=timezone.utc)


def test_tracker_collects_each_touched_window_once():
    t = WindowTracker(timedelta(minutes=1))
    t.add_event(_event(BASE))
    t.add_event(_event(BASE + timedelta(seconds=30)))
    t.add_event(_event(BASE, region="East"))
    assert t.take_touched() == [(W, "East", "Office Supplies"), (W, "West", "Office Supplies")]
    assert t.take_touched() == []  # handed over once per flush


def test_tracker_ends_a_window_only_after_it_has_elapsed():
    t = WindowTracker(timedelta(minutes=1))
    t.add_event(_event(BASE))
    assert t.take_ended(BASE + timedelta(seconds=10)) == []
    assert t.take_ended(W + timedelta(minutes=1)) == [(W, "West", "Office Supplies")]
    assert t.take_ended(W + timedelta(minutes=5)) == []  # scored once


def test_a_late_event_rescores_its_ended_window():
    t = WindowTracker(timedelta(minutes=1))
    t.add_event(_event(BASE))
    t.take_ended(W + timedelta(minutes=2))
    t.add_event(_event(BASE + timedelta(seconds=40)))  # late: its window already ended
    assert t.take_touched() == [(W, "West", "Office Supplies")]
    assert t.take_ended(W + timedelta(minutes=2)) == [(W, "West", "Office Supplies")]


# ---------- zscore_flag ----------

def test_zscore_flags_a_spike():
    zscore, anomalous = zscore_flag(500.0, [10.0, 11.0, 9.0, 10.0, 10.0])
    assert anomalous is True
    assert zscore > 2.5


def test_zscore_needs_three_windows_and_some_spread():
    assert zscore_flag(500.0, [10.0, 11.0]) == (None, False)
    assert zscore_flag(500.0, [10.0, 10.0, 10.0]) == (None, False)
    assert zscore_flag(10.5, [10.0, 11.0, 9.0, 10.0])[1] is False


# ---------- delivery semantics ----------

def test_offsets_are_not_auto_committed(monkeypatch):
    seen = {}
    monkeypatch.setattr(consumer_module, "DeserializingConsumer", lambda conf: seen.update(conf))
    consumer_module.build_consumer()
    assert seen["enable.auto.commit"] is False  # was True: a timer could commit unstored events


class _Recorder:
    def __init__(self, log, fail_on=None):
        self.log, self.fail_on = log, fail_on

    def cursor(self):
        return self

    def __enter__(self):
        return self

    def __exit__(self, *exc):
        return False

    def commit(self, **kwargs):
        self.log.append("kafka_commit" if kwargs else "db_commit")


def test_offsets_are_committed_only_after_the_db_transaction(monkeypatch):
    log = []
    monkeypatch.setattr(consumer_module, "write_raw_batch", lambda cur, events: log.append("raw"))
    monkeypatch.setattr(consumer_module, "recompute_windows", lambda *a: log.append("windows"))
    monkeypatch.setattr(consumer_module, "score_windows", lambda *a: [])
    trackers = {"sales_kpis_1min": WindowTracker(timedelta(minutes=1))}
    consumer_module.flush(_Recorder(log), _Recorder(log), [{}], trackers, BASE)
    assert log == ["raw", "windows", "db_commit", "kafka_commit"]


def test_no_offset_commit_when_the_db_write_fails(monkeypatch):
    log = []

    def boom(cur, events):
        raise RuntimeError("db down")
    monkeypatch.setattr(consumer_module, "write_raw_batch", boom)
    with pytest.raises(RuntimeError):
        consumer_module.flush(_Recorder(log), _Recorder(log), [{}], {}, BASE)
    assert "kafka_commit" not in log  # the batch is replayed after the restart
