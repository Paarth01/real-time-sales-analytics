import os
from datetime import datetime, timedelta, timezone

import consume_and_aggregate as consumer_module
import pytest
import requests
from consume_and_aggregate import (
    ValidationError,
    WindowTracker,
    floor_to_window,
    is_transient,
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


KEY = (W, "West", "Office Supplies")


def test_tracker_collects_each_touched_window_once():
    t = WindowTracker(timedelta(minutes=1))
    t.add_event(_event(BASE))
    t.add_event(_event(BASE + timedelta(seconds=30)))
    t.add_event(_event(BASE, region="East"))
    touched, ended = t.due(BASE)
    assert touched == [(W, "East", "Office Supplies"), KEY] and ended == []
    t.done(touched, ended)
    assert t.due(BASE) == ([], [])  # handed over once per flush


def test_tracker_ends_a_window_only_after_it_has_elapsed():
    t = WindowTracker(timedelta(minutes=1))
    t.add_event(_event(BASE))
    assert t.due(BASE + timedelta(seconds=10))[1] == []
    touched, ended = t.due(W + timedelta(minutes=1))
    assert ended == [KEY]
    t.done(touched, ended)
    assert t.due(W + timedelta(minutes=5)) == ([], [])  # scored once


def test_work_stays_pending_until_the_flush_commits():
    t = WindowTracker(timedelta(minutes=1))
    t.add_event(_event(BASE))
    first = t.due(W + timedelta(minutes=2))
    assert t.due(W + timedelta(minutes=2)) == first  # no done(): the failed flush is redone in full


def test_a_late_event_rescores_its_ended_window():
    t = WindowTracker(timedelta(minutes=1))
    t.add_event(_event(BASE))
    t.done(*t.due(W + timedelta(minutes=2)))
    t.add_event(_event(BASE + timedelta(seconds=40)))  # late: its window already ended
    assert t.due(W + timedelta(minutes=2)) == ([KEY], [KEY])


# ---------- zscore_flag ----------

def test_zscore_flags_a_spike():
    zscore, anomalous = zscore_flag(500.0, [10.0, 11.0, 9.0, 10.0, 10.0])
    assert anomalous is True
    assert zscore > 2.5


def test_zscore_is_clamped_to_the_column():
    zscore, anomalous = zscore_flag(1e9, [10.0, 11.0, 9.0])
    assert zscore == 9999.9999 and anomalous  # NUMERIC(8, 4): a bigger value made the flush fail forever


def test_zscore_needs_three_windows_and_some_spread():
    assert zscore_flag(500.0, [10.0, 11.0]) == (None, False)
    assert zscore_flag(500.0, [10.0, 10.0, 10.0]) == (None, False)
    assert zscore_flag(10.5, [10.0, 11.0, 9.0, 10.0])[1] is False


# ---------- values PostgreSQL would reject ----------

@pytest.mark.parametrize("override", [
    {"transaction_id": "order-42"},           # raw_sales.transaction_id is a UUID
    {"region": "We\x00st"},                  # Postgres text can't hold NUL
    {"unit_price": float("inf")},
    {"unit_price": float("nan")},
    {"unit_price": 1e9},                      # NUMERIC(10, 2)
    {"quantity": 100_000, "unit_price": 1e6}, # revenue NUMERIC(12, 2)
    {"quantity": 2**31},                      # INTEGER
    {"quantity": 0.5},                        # int() makes it 0, which the CHECK rejects
    {"store_id": 2**31},
    {"region": "W" * 201},                    # a 3000-character region overflowed a btree index entry
    {"timestamp": "9999-12-31T23:59:59-01:00"},  # window arithmetic overflowed datetime
    {"timestamp": "0001-01-01T00:00:00+01:00"},
    {"unit_price": 99_999_999.995},           # rounds to 100000000.00 in NUMERIC(10, 2)
    {"quantity": 821_811, "unit_price": 12_168.247852},  # stored price 12168.25: revenue overflows
    {"unit_price": 1e26},                     # too many digits to round: raised InvalidOperation
    {"unit_price": -1e26},
])
def test_values_the_database_rejects_are_invalid(override):
    with pytest.raises(ValidationError):
        validate_event(make_event(**override))  # was accepted, then failed every flush


def test_ids_and_timestamps_are_stored_canonically():
    e = validate_event(make_event(transaction_id="urn:uuid:11111111-1111-1111-1111-111111111111",
                                  timestamp="2026-07-15T10:00:30+16:30"))
    assert e["transaction_id"] == "11111111-1111-1111-1111-111111111111"  # Postgres rejected the urn form
    assert e["ts"].utcoffset() == timedelta(0)                             # ... and a +16:30 offset
    assert e["ts"] == datetime(2026, 7, 14, 17, 30, 30, tzinfo=timezone.utc)


@pytest.mark.parametrize("override", [
    {"unit_price": 99_999_999.994},                    # rounds to 99999999.99
    {"quantity": 4_859, "unit_price": 2_058_036.633459},  # stored price 2058036.63: revenue 9999999985.17
    {"unit_price": 0.004},
])
def test_values_that_fit_after_rounding_are_valid(override):
    validate_event(make_event(**override))  # Postgres rounds the price to cents before the revenue


def test_registry_outages_are_transient_and_bad_data_is_not():
    from confluent_kafka.schema_registry.error import SchemaRegistryError
    from confluent_kafka.serialization import SerializationError
    assert is_transient(requests.ConnectionError("registry down"))
    assert is_transient(SchemaRegistryError(503, 50301, "unavailable"))
    for status in (401, 403, 408, 429):  # auth, timeout, rate limit: the registry, not the message
        assert is_transient(SchemaRegistryError(status, status * 100, "registry trouble"))
    assert not is_transient(SchemaRegistryError(404, 40403, "schema not found"))
    assert not is_transient(SchemaRegistryError(422, 42202, "invalid schema"))
    assert not is_transient(SerializationError("Unexpected magic byte 7"))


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


# ---------- run() ----------

class _Msg:
    def __init__(self, value):
        self._value = value

    def value(self):
        return self._value


class _FakeConsumer:
    """poll() hands out `script` items in order: a raw event dict, an exception to raise, or a
    callable run first (to send a signal mid-poll). Records commits against the flushed rows."""

    def __init__(self, script, log):
        self.script, self.log = list(script), log

    def subscribe(self, topics):
        pass

    def poll(self, timeout):
        if not self.script:
            import signal
            signal.raise_signal(signal.SIGTERM)  # nothing left: stop the loop like `docker stop`
            return None
        item = self.script.pop(0)
        if callable(item):
            item = item()
        if isinstance(item, Exception):
            raise item
        return _Msg(item)

    def commit(self, asynchronous=True):
        self.log.append("kafka_commit")

    def close(self):
        self.log.append("close")


def _run(monkeypatch, script, log=None, flush_interval=3600):
    log, stored = ([] if log is None else log), []
    consumer = _FakeConsumer(script, log)
    monkeypatch.setattr(consumer_module, "wait_for_db", lambda: None)
    monkeypatch.setattr(consumer_module, "connect_db", lambda: _Recorder(log))
    monkeypatch.setattr(consumer_module, "build_consumer", lambda: consumer)
    monkeypatch.setattr(consumer_module, "load_unscored", lambda *a: None)
    monkeypatch.setattr(consumer_module, "migrate", lambda conn: None)
    monkeypatch.setattr(consumer_module, "FLUSH_INTERVAL_SECONDS", flush_interval)
    monkeypatch.setattr(consumer_module, "write_raw_batch",
                        lambda cur, events: (stored.extend(e["transaction_id"] for e in events), log.append("raw")))
    monkeypatch.setattr(consumer_module, "recompute_windows", lambda *a: None)
    monkeypatch.setattr(consumer_module, "score_windows", lambda *a: [])
    monkeypatch.setattr(_Recorder, "close", lambda self: None, raising=False)
    consumer_module.run()
    return log, stored


def _ids(n):
    return [f"{i:08d}-1111-1111-1111-111111111111" for i in range(n)]


def test_run_stores_every_polled_event_before_committing(monkeypatch):
    ids = _ids(3)
    log, stored = _run(monkeypatch, [make_event(transaction_id=i) for i in ids])
    assert stored == ids
    assert log == ["raw", "db_commit", "kafka_commit", "close"]


def test_a_stop_signal_mid_poll_keeps_the_message_in_hand(monkeypatch):
    import signal
    ids = _ids(2)

    def second_message_with_signal():
        signal.raise_signal(signal.SIGINT)  # Ctrl-C while poll() returns: its offset is already stored
        return make_event(transaction_id=ids[1])
    log, stored = _run(monkeypatch, [make_event(transaction_id=ids[0]), second_message_with_signal])
    assert stored == ids  # was lost: KeyboardInterrupt dropped it and the shutdown commit skipped it
    assert log.index("kafka_commit") > log.index("db_commit")


def test_undecodable_messages_are_skipped(monkeypatch):
    from confluent_kafka.error import ValueDeserializationError
    from confluent_kafka.serialization import SerializationError
    ids = _ids(2)
    bad = ValueDeserializationError(exception=SerializationError("Unexpected magic byte 7"))
    log, stored = _run(monkeypatch, [make_event(transaction_id=ids[0]), bad, make_event(transaction_id=ids[1])])
    assert stored == ids and "kafka_commit" in log


def test_a_registry_outage_stops_the_consumer_without_committing(monkeypatch):
    from confluent_kafka.error import ValueDeserializationError
    down = ValueDeserializationError(exception=requests.ConnectionError("registry down"))
    log = []
    with pytest.raises(ValueDeserializationError):
        _run(monkeypatch, [make_event(), down], log)
    assert "kafka_commit" not in log  # was skipped and committed: the event was lost


def test_periodic_flushes_store_every_event_before_each_commit(monkeypatch):
    ids = _ids(3)
    log, stored = _run(monkeypatch, [make_event(transaction_id=i) for i in ids], flush_interval=0)
    assert stored == ids
    commits = [i for i, entry in enumerate(log) if entry == "kafka_commit"]
    assert len(commits) >= 3 and all(log[i - 1] == "db_commit" for i in commits)


def test_run_restores_the_signal_handlers(monkeypatch):
    import signal
    before = signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)
    _run(monkeypatch, [make_event()])
    assert (signal.getsignal(signal.SIGINT), signal.getsignal(signal.SIGTERM)) == before  # Ctrl-C works again


def test_a_second_stop_signal_leaves_at_once_without_committing(monkeypatch):
    import signal

    def stuck_poll():  # e.g. a Schema Registry that accepted the connection but never answers
        signal.raise_signal(signal.SIGINT)
        signal.raise_signal(signal.SIGINT)
        return make_event()
    log = []
    with pytest.raises(KeyboardInterrupt):
        _run(monkeypatch, [stuck_poll], log)
    assert "kafka_commit" not in log and "db_commit" not in log  # the batch is replayed


def test_the_migration_file_is_what_the_consumer_runs():
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    with open(os.path.join(root, "db", "migrations", "001_kpi_delivery_state.sql"), encoding="utf-8") as f:
        assert f.read() == consumer_module.MIGRATION_SQL
    with open(os.path.join(root, "db", "init.sql"), encoding="utf-8") as f:
        assert consumer_module.MIGRATION_SQL.rstrip() in f.read()  # fresh databases get it too
