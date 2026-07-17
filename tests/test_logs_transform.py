# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import datetime as dt

from et2otlp.otlp.logs import build_log_documents


def test_trace_and_span_ids_pass_through_as_hex():
    rows = [
        {
            "TIMESTAMP": dt.datetime(2025, 6, 22, 12, 0, 0),
            "OBSERVED_TIMESTAMP": None,
            "RECORD_TYPE": "LOG",
            "RECORD": {"severity_text": "ERROR", "severity_number": 17},
            "RECORD_ATTRIBUTES": {},
            "RESOURCE_ATTRIBUTES": {},
            "SCOPE": {},
            "TRACE": {
                "trace_id": "6992e9febf0b97f45b34a62e54936adb",
                "span_id": "b4c28078330873a2",
            },
            "VALUE": "boom",
        }
    ]
    rec = build_log_documents(rows)[0]["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]
    assert rec["traceId"] == "6992e9febf0b97f45b34a62e54936adb"
    assert rec["spanId"] == "b4c28078330873a2"
    assert rec["severityNumber"] == 17
    assert "observedTimeUnixNano" not in rec  # None omitted


def test_groups_by_resource_then_scope():
    base_ts = dt.datetime(2025, 6, 22, 12, 0, 0)
    rows = [
        _log_row(base_ts, resource={"snow.database.name": "A"}, scope={"name": "s1"}, msg="a1"),
        _log_row(base_ts, resource={"snow.database.name": "A"}, scope={"name": "s2"}, msg="a2"),
        _log_row(base_ts, resource={"snow.database.name": "B"}, scope={"name": "s1"}, msg="b1"),
    ]
    docs = build_log_documents(rows)
    # Two distinct resources -> two documents.
    assert len(docs) == 2
    # Resource A has two scopes.
    doc_a = next(
        d
        for d in docs
        if d["resourceLogs"][0]["resource"]["attributes"][0]["value"]["stringValue"] == "A"
    )
    assert len(doc_a["resourceLogs"][0]["scopeLogs"]) == 2


def test_object_body_maps_to_kvlist():
    # LogRecord.Body is a polymorphic AnyValue: an object body becomes a kvlist,
    # not a stringified blob (ingest preserves the structure).
    rows = [_log_row(dt.datetime(2025, 6, 22, 12, 0, 0), value={"k": "v"})]
    rec = build_log_documents(rows)[0]["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]
    assert rec["body"] == {"kvlistValue": {"values": [{"key": "k", "value": {"stringValue": "v"}}]}}


def test_string_body_maps_to_string_value():
    rows = [_log_row(dt.datetime(2025, 6, 22, 12, 0, 0), value="hello")]
    rec = build_log_documents(rows)[0]["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]
    assert rec["body"] == {"stringValue": "hello"}


def test_empty_rows_yield_no_documents():
    assert build_log_documents([]) == []


def _log_row(ts, resource=None, scope=None, msg="msg", value=None):
    return {
        "TIMESTAMP": ts,
        "OBSERVED_TIMESTAMP": ts,
        "RECORD_TYPE": "LOG",
        "RECORD": {"severity_text": "INFO"},
        "RECORD_ATTRIBUTES": {},
        "RESOURCE_ATTRIBUTES": resource if resource is not None else {},
        "SCOPE": scope if scope is not None else {},
        "TRACE": None,
        "VALUE": value if value is not None else msg,
    }
