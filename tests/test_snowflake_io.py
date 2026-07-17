# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import datetime as dt
import json

import pytest

from et2otlp.snowflake_io import SnowflakeIO, _normalize_row


class FakeRow:
    def __init__(self, values=None, d=None):
        self._values = values or []
        self._d = d or {}

    def __getitem__(self, i):
        return self._values[i]

    def as_dict(self):
        return self._d


class FakeDF:
    def __init__(self, rows):
        self._rows = rows

    def collect(self):
        return self._rows


class FakeSession:
    def __init__(self):
        self.queries = []
        self.has_data_value = True
        self.stream_rows = []

    def sql(self, query):
        self.queries.append(query)
        if "SYSTEM$STREAM_HAS_DATA" in query:
            return FakeDF([FakeRow(values=[self.has_data_value])])
        if query.startswith("SELECT * FROM"):
            return FakeDF(self.stream_rows)
        return FakeDF([])


def test_normalize_row_parses_objects_and_unwraps_value():
    raw = {
        "TIMESTAMP": dt.datetime(2025, 6, 22, 12, 0, 0),
        "RECORD": json.dumps({"severity_text": "INFO"}),
        "RESOURCE_ATTRIBUTES": json.dumps({"snow.database.name": "A"}),
        "TRACE": None,
        "VALUE": json.dumps("hello world"),  # VARIANT string comes back quoted
    }
    out = _normalize_row(raw)
    assert out["RECORD"] == {"severity_text": "INFO"}
    assert out["RESOURCE_ATTRIBUTES"] == {"snow.database.name": "A"}
    assert out["VALUE"] == "hello world"  # unwrapped
    assert out["TRACE"] is None


def test_stream_has_data_bool_and_string():
    s = FakeSession()
    io = SnowflakeIO(s)
    s.has_data_value = True
    assert io.stream_has_data("DB.S.STREAM") is True
    s.has_data_value = "false"
    assert io.stream_has_data("DB.S.STREAM") is False


def test_read_stream_normalizes():
    s = FakeSession()
    s.stream_rows = [
        FakeRow(d={"RECORD": json.dumps({"severity_text": "INFO"}), "VALUE": json.dumps("hi")})
    ]
    io = SnowflakeIO(s)
    rows = io.read_stream("DB.S.STREAM")
    assert rows[0]["RECORD"] == {"severity_text": "INFO"}
    assert rows[0]["VALUE"] == "hi"


def test_advance_offset_consumes_stream_via_dml():
    s = FakeSession()
    io = SnowflakeIO(s)
    io.advance_offset("DB.S.STREAM", "DB.S.AUDIT")
    dml = s.queries[-1]
    assert dml.startswith("INSERT INTO DB.S.AUDIT")
    assert "FROM DB.S.STREAM" in dml
    assert "COUNT(*)" in dml


def test_transaction_helpers():
    s = FakeSession()
    io = SnowflakeIO(s)
    io.begin()
    io.commit()
    io.rollback()
    assert s.queries == ["BEGIN", "COMMIT", "ROLLBACK"]


@pytest.mark.parametrize(
    "bad_name",
    [
        "EVENTS'); DROP TABLE X; --",  # quote-breakout attempt
        "DB.S.STREAM; DROP",  # statement separator
        "DB.S.STREAM WHERE 1=1",  # whitespace / injected clause
        "DB.S.(STREAM)",  # parentheses
        "",  # empty
    ],
)
def test_invalid_identifiers_rejected(bad_name):
    s = FakeSession()
    io = SnowflakeIO(s)
    with pytest.raises(ValueError):
        io.stream_has_data(bad_name)
    with pytest.raises(ValueError):
        io.read_stream(bad_name)
    with pytest.raises(ValueError):
        io.advance_offset(bad_name, "DB.S.AUDIT")
    with pytest.raises(ValueError):
        io.advance_offset("DB.S.STREAM", bad_name)
    # no SQL should have been issued for a rejected identifier
    assert s.queries == []


def test_valid_identifiers_accepted():
    s = FakeSession()
    io = SnowflakeIO(s)
    # bare dotted FQN and quoted identifiers both pass
    assert io.stream_has_data("DB.S.STREAM") is True
    io.read_stream('DB."My Schema"."Weird Stream"')
    io.advance_offset("DB.S.STREAM", "DB.S.AUDIT")
