# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Conformance tests: transform output must be valid OTLP per the proto schema.

Auto-skipped if opentelemetry-proto is not installed (a dev-only dependency).
Uses realistic OTLP-shaped inputs -- notably real 16-byte trace ids and 8-byte
span ids as hex -- because the validator checks the OTLP hex-id encoding.

See tests/_otlp_spec.py for what "valid" means (structural proto validation plus
the OTLP-JSON deviations ParseDict cannot see).
"""

from __future__ import annotations

import datetime as dt

import pytest

pytest.importorskip("opentelemetry.proto.collector.logs.v1")

from et2otlp.otlp.events import build_event_documents
from et2otlp.otlp.logs import build_log_documents
from et2otlp.otlp.metrics import build_metric_documents
from et2otlp.otlp.traces import build_trace_documents

from tests._otlp_spec import assert_valid_otlp

TS = dt.datetime(2025, 6, 22, 12, 0, 0)
START = dt.datetime(2025, 6, 22, 11, 59, 59)

# Realistic OTLP ids: 16-byte trace, 8-byte span (the validator checks hex/len).
TRACE_ID = "5b8efff798038103d269b633813fc60c"
SPAN_ID = "eee19b7ec3c1b174"
PARENT_SPAN_ID = "eee19b7ec3c1b173"


def _row(record_type, record, value=None, trace=None, ra=None):
    return {
        "TIMESTAMP": TS,
        "START_TIMESTAMP": START,
        "OBSERVED_TIMESTAMP": TS,
        "RECORD_TYPE": record_type,
        "RECORD": record,
        "RECORD_ATTRIBUTES": ra or {},
        "RESOURCE_ATTRIBUTES": {
            "snow.database.name": "MY_DB",
            "telemetry.sdk.language": "python",
        },
        "SCOPE": {"name": "com.sample.MyClass"},
        "TRACE": trace,
        "VALUE": value,
    }


def test_logs_output_is_valid_otlp():
    rows = [
        _row(
            "LOG",
            {"severity_text": "INFO"},
            value="hello world",
            ra={"code.function": "main", "code.lineno": 149},
            trace={"trace_id": TRACE_ID, "span_id": SPAN_ID},
        ),
    ]
    docs = build_log_documents(rows)
    assert docs
    for doc in docs:
        assert_valid_otlp(doc, "logs")


def test_traces_output_is_valid_otlp():
    trace = {"trace_id": TRACE_ID, "span_id": SPAN_ID}
    rows = [
        _row(
            "SPAN",
            {
                "name": "myproc",
                "kind": "SPAN_KIND_INTERNAL",
                "parent_span_id": PARENT_SPAN_ID,
                "status": "STATUS_CODE_OK",
            },
            trace=trace,
            ra={"db.query.text": "SELECT 1"},
        ),
        _row("SPAN_EVENT", {"name": "checkpoint"}, trace=trace, ra={"k": "v"}),
    ]
    docs = build_trace_documents(rows)
    assert docs
    for doc in docs:
        assert_valid_otlp(doc, "traces")


def test_metrics_output_is_valid_otlp():
    rows = [
        _row(
            "METRIC",
            {
                "metric": {"name": "process.memory.usage", "unit": "bytes"},
                "metric_type": "gauge",
                "value_type": "INT",
            },
            value=1024,
        ),
        _row(
            "METRIC",
            {
                "metric": {"name": "process.cpu.utilization", "unit": "1"},
                "metric_type": "sum",
                "value_type": "DOUBLE",
            },
            value=0.42,
        ),
    ]
    docs = build_metric_documents(rows)
    assert docs
    for doc in docs:
        assert_valid_otlp(doc, "metrics")


def test_events_output_is_valid_otlp():
    rows = [
        _row(
            "EVENT",
            {"name": "iceberg_auto_refresh", "severity_text": "ERROR"},
            value={"snapshot_state": "errored"},
            ra={"snow.snapshot.id": 123},
        ),
    ]
    # EVENT rows map to the logs signal.
    docs = build_event_documents(rows)
    assert docs
    for doc in docs:
        assert_valid_otlp(doc, "logs")


def test_validator_rejects_unknown_field():
    from google.protobuf.json_format import ParseError

    bad = {"resourceLogs": [{"resource": {"bogusField": 1}}]}
    with pytest.raises(ParseError):
        assert_valid_otlp(bad, "logs")


def test_validator_rejects_malformed_trace_id():
    # A too-short / non-hex trace id violates the OTLP hex encoding.
    bad = {"resourceSpans": [{"scopeSpans": [{"spans": [{"traceId": "abc", "spanId": SPAN_ID}]}]}]}
    with pytest.raises(AssertionError):
        assert_valid_otlp(bad, "traces")


def test_validator_rejects_string_enum():
    # OTLP JSON requires integer enums; a name string must be rejected.
    #
    # This is a HARD failure by design (not a warning). The OTLP spec says enum
    # fields MUST be integers and enum name strings MUST NOT be used, but real
    # protobuf JSON decoders (including the collector's) are lenient and accept
    # both -- so a string enum would likely still round-trip in practice. We keep
    # it strict here because (a) this is a test-time conformance check, not the
    # runtime path, and (b) our emitters always produce integers (_SPAN_KIND,
    # _STATUS_CODE, severity maps), so the check only guards against a future
    # regression. If assert_valid_otlp is ever reused in the runtime pipeline,
    # reconsider downgrading this specific check to a warning so a soft, decoder-
    # tolerated deviation doesn't crash a stream drain.
    bad = {
        "resourceSpans": [
            {
                "scopeSpans": [
                    {
                        "spans": [
                            {"traceId": TRACE_ID, "spanId": SPAN_ID, "kind": "SPAN_KIND_INTERNAL"}
                        ]
                    }
                ]
            }
        ]
    }
    with pytest.raises(AssertionError):
        assert_valid_otlp(bad, "traces")
