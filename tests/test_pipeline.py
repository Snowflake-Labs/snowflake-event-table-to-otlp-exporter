# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import datetime as dt

import pytest

from et2otlp.config import Config
from et2otlp.pipeline import run_once
from et2otlp.sinks.kafka import KafkaProduceError


def _cfg():
    return Config(
        stream="DB.S.STREAM",
        audit_table="DB.S.AUDIT",
    )


def _log_row(msg="m", record_type="LOG"):
    return {
        "TIMESTAMP": dt.datetime(2025, 6, 22, 12, 0, 0),
        "OBSERVED_TIMESTAMP": dt.datetime(2025, 6, 22, 12, 0, 0),
        "RECORD_TYPE": record_type,
        "RECORD": {"severity_text": "INFO"},
        "RECORD_ATTRIBUTES": {},
        "RESOURCE_ATTRIBUTES": {"snow.database.name": "A"},
        "SCOPE": {"name": "s"},
        "TRACE": None,
        "VALUE": msg,
    }


class FakeIO:
    def __init__(self, events, rows, has_data=True):
        self._events = events
        self._rows = rows
        self._has_data = has_data

    def stream_has_data(self, stream):
        self._events.append("has_data")
        return self._has_data

    def read_stream(self, stream):
        self._events.append("read")
        return self._rows

    def advance_offset(self, stream, audit_table):
        self._events.append("advance")

    def begin(self):
        self._events.append("begin")

    def commit(self):
        self._events.append("commit")

    def rollback(self):
        self._events.append("rollback")


class RecordingProducer:
    def __init__(self, events, fail=False):
        self._events = events
        self._fail = fail

    def produce_all(self, pairs):
        self._events.append("produce")
        if self._fail:
            raise KafkaProduceError("delivery failed")
        return len(pairs)


def test_happy_path_orders_produce_before_commit():
    events: list[str] = []
    io = FakeIO(events, rows=[_log_row("a"), _log_row("b")])
    producer = RecordingProducer(events)

    summary = run_once(session=None, cfg=_cfg(), producer=producer, io=io)

    assert events == ["has_data", "begin", "read", "produce", "advance", "commit"]
    assert summary.consumed == 2
    assert summary.produced_documents == 1  # same resource -> one doc
    assert summary.processed_by_type == {"LOG": 2}


def test_empty_stream_skips_transaction():
    events: list[str] = []
    io = FakeIO(events, rows=[], has_data=False)
    producer = RecordingProducer(events)

    summary = run_once(session=None, cfg=_cfg(), producer=producer, io=io)

    assert events == ["has_data"]  # no begin/commit, no produce
    assert summary.consumed == 0
    assert summary.produced_documents == 0


def test_produce_failure_rolls_back_and_does_not_advance():
    events: list[str] = []
    io = FakeIO(events, rows=[_log_row("a")])
    producer = RecordingProducer(events, fail=True)

    with pytest.raises(KafkaProduceError):
        run_once(session=None, cfg=_cfg(), producer=producer, io=io)

    # Rolled back; offset never advanced; no commit.
    assert "advance" not in events
    assert "commit" not in events
    assert events == ["has_data", "begin", "read", "produce", "rollback"]


def test_all_rows_skipped_still_advances_offset():
    events: list[str] = []
    io = FakeIO(events, rows=[_log_row("x", "MYSTERY_A"), _log_row("y", "MYSTERY_B")])
    producer = RecordingProducer(events)

    summary = run_once(session=None, cfg=_cfg(), producer=producer, io=io)

    # No documents produced, but stream drained (advance + commit) so it does
    # not loop forever on unsupported rows.
    assert "produce" not in events  # no documents -> produce_all not called
    assert events == ["has_data", "begin", "read", "advance", "commit"]
    assert summary.produced_documents == 0
    assert summary.skipped_by_type == {"MYSTERY_A": 1, "MYSTERY_B": 1}
