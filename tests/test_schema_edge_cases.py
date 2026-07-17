# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Edge-case coverage for the schema-driven transform.

These target shapes the golden fixtures do not exercise: metric value_type EMPTY /
BOOLEAN, histograms with optional fields absent, span status dict shapes, links,
dropped counts, log body polymorphism, severity_number precedence,
scope version/attributes, and timestamp/id encoding.
"""

from __future__ import annotations

import datetime as dt

import pytest

from et2otlp.otlp.events import build_event_documents
from et2otlp.otlp.logs import build_log_documents
from et2otlp.otlp.metrics import build_metric_documents
from et2otlp.otlp.traces import build_trace_documents

TS = dt.datetime(2025, 6, 22, 12, 0, 0)
START = dt.datetime(2025, 6, 22, 11, 59, 59)
EPOCH = dt.datetime(1970, 1, 1, 0, 0, 0)


def _row(
    record_type,
    record,
    value=None,
    trace=None,
    ra=None,
    scope=None,
    scope_attrs=None,
    start=START,
    ts=TS,
    observed=TS,
):
    return {
        "TIMESTAMP": ts,
        "START_TIMESTAMP": start,
        "OBSERVED_TIMESTAMP": observed,
        "RECORD_TYPE": record_type,
        "RECORD": record,
        "RECORD_ATTRIBUTES": ra or {},
        "RESOURCE_ATTRIBUTES": {"snow.database.name": "DB"},
        "SCOPE": scope if scope is not None else {},
        "SCOPE_ATTRIBUTES": scope_attrs,
        "TRACE": trace,
        "VALUE": value,
    }


def _metric(rows):
    return build_metric_documents(rows)[0]["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]


def _span(rows):
    return build_trace_documents(rows)[0]["resourceSpans"][0]["scopeSpans"][0]["spans"][0]


def _log(rows):
    return build_log_documents(rows)[0]["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]


# --- Metrics: value types ---------------------------------------------------


class TestMetricValueTypes:
    def test_empty_value_type_emits_no_numeric(self):
        rows = [
            _row(
                "METRIC",
                {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "EMPTY"},
                value=None,
            )
        ]
        dp = _metric(rows)["gauge"]["dataPoints"][0]
        assert "asInt" not in dp and "asDouble" not in dp

    def test_boolean_value_type_carried_as_attributes(self):
        # OTLP NumberDataPoint has no bool; a BOOLEAN metric emits no numeric value
        # and carries the bool on attributes instead.
        rows = [
            _row(
                "METRIC",
                {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "BOOLEAN"},
                value=True,
            )
        ]
        dp = _metric(rows)["gauge"]["dataPoints"][0]
        assert "asInt" not in dp and "asDouble" not in dp
        attrs = {a["key"]: a["value"] for a in dp["attributes"]}
        assert attrs["et2otlp.value_type"] == {"stringValue": "BOOLEAN"}
        assert attrs["et2otlp.value"] == {"boolValue": True}

    def test_boolean_value_type_false_bool_value(self):
        rows = [
            _row(
                "METRIC",
                {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "BOOLEAN"},
                value=False,
            )
        ]
        dp = _metric(rows)["gauge"]["dataPoints"][0]
        assert "asInt" not in dp and "asDouble" not in dp
        attrs = {a["key"]: a["value"] for a in dp["attributes"]}
        assert attrs["et2otlp.value"] == {"boolValue": False}

    def test_boolean_value_type_null_value_marks_type_only(self):
        rows = [
            _row(
                "METRIC",
                {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "BOOLEAN"},
                value=None,
            )
        ]
        dp = _metric(rows)["gauge"]["dataPoints"][0]
        attrs = {a["key"]: a["value"] for a in dp["attributes"]}
        assert attrs["et2otlp.value_type"] == {"stringValue": "BOOLEAN"}
        assert "et2otlp.value" not in attrs

    def test_int_value_type_honored_for_float_value(self):
        # Declared INT wins even if the stored value is a Python float.
        rows = [
            _row(
                "METRIC",
                {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "INT"},
                value=5.0,
            )
        ]
        dp = _metric(rows)["gauge"]["dataPoints"][0]
        assert dp["asInt"] == "5" and "asDouble" not in dp

    def test_gauge_start_timestamp_zero_is_emitted(self):
        rows = [
            _row(
                "METRIC",
                {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "INT"},
                value=0,
                start=EPOCH,
            )
        ]
        assert _metric(rows)["gauge"]["dataPoints"][0]["startTimeUnixNano"] == "0"

    def test_description_and_unit_omitted_when_empty(self):
        rows = [
            _row(
                "METRIC",
                {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "INT"},
                value=1,
            )
        ]
        metric = _metric(rows)
        assert "description" not in metric and "unit" not in metric


class TestMetricAggregation:
    @pytest.mark.parametrize(
        "temporality,expected",
        [
            ("cumulative", 2),
            ("delta", 1),
            ("unspecified", 0),
        ],
    )
    def test_temporality_variants(self, temporality, expected):
        record = {
            "metric": {"name": "m"},
            "metric_type": "sum",
            "value_type": "INT",
            "aggregation_temporality": temporality,
        }
        rows = [_row("METRIC", record, value=1)]
        assert _metric(rows)["sum"]["aggregationTemporality"] == expected

    def test_temporality_omitted_when_absent(self):
        # Not present in the row -> not emitted (no fabricated CUMULATIVE default).
        rows = [
            _row(
                "METRIC",
                {"metric": {"name": "m"}, "metric_type": "sum", "value_type": "INT"},
                value=1,
            )
        ]
        assert "aggregationTemporality" not in _metric(rows)["sum"]

    def test_is_monotonic_omitted_when_absent(self):
        rows = [
            _row(
                "METRIC",
                {"metric": {"name": "m"}, "metric_type": "sum", "value_type": "INT"},
                value=1,
            )
        ]
        assert "isMonotonic" not in _metric(rows)["sum"]

    def test_is_monotonic_emitted_when_present(self):
        rows = [
            _row(
                "METRIC",
                {
                    "metric": {"name": "m"},
                    "metric_type": "sum",
                    "value_type": "INT",
                    "is_monotonic": False,
                },
                value=1,
            )
        ]
        assert _metric(rows)["sum"]["isMonotonic"] is False


class TestMetricValueShapes:
    def test_histogram_omits_absent_optional_fields(self):
        value = {"count": 5, "bucket_counts": [5], "explicit_bounds": [], "flags": 0}
        rows = [
            _row(
                "METRIC",
                {
                    "metric": {"name": "h"},
                    "metric_type": "histogram",
                    "aggregation_temporality": "delta",
                },
                value=value,
            )
        ]
        dp = _metric(rows)["histogram"]["dataPoints"][0]
        assert dp["count"] == "5"
        assert dp["bucketCounts"] == ["5"]
        assert "sum" not in dp and "min" not in dp and "max" not in dp

    def test_summary_quantile_values(self):
        value = {
            "count": 10,
            "sum": 5.0,
            "quantile_values": [{"quantile": 0.5, "value": 1.0}],
            "flags": 0,
        }
        rows = [_row("METRIC", {"metric": {"name": "s"}, "metric_type": "summary"}, value=value)]
        dp = _metric(rows)["summary"]["dataPoints"][0]
        assert dp["quantileValues"] == [{"quantile": 0.5, "value": 1.0}]
        assert dp["count"] == "10"


# --- Traces -----------------------------------------------------------------


class TestSpanStatus:
    def test_status_dict_code_and_message(self):
        rows = [
            _row(
                "SPAN",
                {"name": "p", "status": {"code": "STATUS_CODE_ERROR", "message": "boom"}},
                trace={"trace_id": "t", "span_id": "s"},
            )
        ]
        assert _span(rows)["status"] == {"code": 2, "message": "boom"}

    def test_status_dict_code_only_omits_message(self):
        rows = [
            _row(
                "SPAN",
                {"name": "p", "status": {"code": "STATUS_CODE_OK"}},
                trace={"trace_id": "t", "span_id": "s"},
            )
        ]
        assert _span(rows)["status"] == {"code": 1}

    def test_status_legacy_string_shape(self):
        rows = [
            _row(
                "SPAN",
                {"name": "p", "status": "STATUS_CODE_ERROR"},
                trace={"trace_id": "t", "span_id": "s"},
            )
        ]
        assert _span(rows)["status"] == {"code": 2}


class TestSpanFields:
    def test_links_with_all_fields(self):
        rows = [
            _row(
                "SPAN",
                {
                    "name": "p",
                    "links": [
                        {
                            "trace_id": "aa",
                            "span_id": "bb",
                            "trace_state": "k=v",
                            "attributes": {"ref": "x"},
                            "dropped_attributes_count": 3,
                        },
                    ],
                },
                trace={"trace_id": "t", "span_id": "s"},
            )
        ]
        link = _span(rows)["links"][0]
        assert link["traceId"] == "aa"
        assert link["spanId"] == "bb"
        assert link["traceState"] == "k=v"
        assert link["droppedAttributesCount"] == 3
        assert link["attributes"][0]["key"] == "ref"

    def test_empty_links_omitted(self):
        rows = [_row("SPAN", {"name": "p", "links": []}, trace={"trace_id": "t", "span_id": "s"})]
        assert "links" not in _span(rows)

    def test_trace_state_present(self):
        rows = [
            _row(
                "SPAN", {"name": "p", "trace_state": "a=b"}, trace={"trace_id": "t", "span_id": "s"}
            )
        ]
        assert _span(rows)["traceState"] == "a=b"

    def test_dropped_counts_nonzero_emitted_zero_omitted(self):
        rows = [
            _row(
                "SPAN",
                {"name": "p", "dropped_attributes_count": 4, "dropped_events_count": 0},
                trace={"trace_id": "t", "span_id": "s"},
            )
        ]
        span = _span(rows)
        assert span["droppedAttributesCount"] == 4
        assert "droppedEventsCount" not in span

    def test_span_event_dropped_attributes_count(self):
        rows = [
            _row(
                "SPAN_EVENT",
                {"name": "e", "dropped_attributes_count": 2},
                trace={"trace_id": "t", "span_id": "s"},
            )
        ]
        event = _span(rows)["events"][0]
        assert event["droppedAttributesCount"] == 2


# --- Logs / Events ----------------------------------------------------------


class TestLogBody:
    @pytest.mark.parametrize(
        "value,expected",
        [
            ("hi", {"stringValue": "hi"}),
            (5, {"intValue": "5"}),
            (1.5, {"doubleValue": 1.5}),
            (True, {"boolValue": True}),
            ([1, 2], {"arrayValue": {"values": [{"intValue": "1"}, {"intValue": "2"}]}}),
            (
                {"k": "v"},
                {"kvlistValue": {"values": [{"key": "k", "value": {"stringValue": "v"}}]}},
            ),
        ],
    )
    def test_body_any_value_types(self, value, expected):
        rows = [_row("LOG", {"severity_text": "INFO"}, value=value)]
        assert _log(rows)["body"] == expected

    def test_null_body_is_omitted(self):
        # Present-but-null VALUE -> no body field (not a fabricated empty string).
        rows = [_row("LOG", {"severity_text": "INFO"}, value=None)]
        assert "body" not in _log(rows)

    def test_bytes_body_base64(self):
        rows = [_row("LOG", {"severity_text": "INFO"}, value=b"xy")]
        assert _log(rows)["body"] == {"bytesValue": "eHk="}


class TestSeverityNumber:
    def test_carried_number_emitted(self):
        # The carried severity_number is emitted verbatim (no text-derived override).
        rows = [_row("LOG", {"severity_text": "INFO", "severity_number": 99}, value="x")]
        assert _log(rows)["severityNumber"] == 99

    def test_number_omitted_when_absent(self):
        # No derivation from severity_text: absent number -> no severityNumber.
        rows = [_row("LOG", {"severity_text": "ERROR"}, value="x")]
        assert "severityNumber" not in _log(rows)

    def test_event_carried_number(self):
        rows = [
            _row(
                "EVENT",
                {"name": "e", "severity_text": "INFO", "severity_number": 42},
                value={"k": "v"},
            )
        ]
        rec = build_event_documents(rows)[0]["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]
        assert rec["severityNumber"] == 42


# --- Common / encoding ------------------------------------------------------


class TestScope:
    def test_version_and_attributes_emitted(self):
        rows = [
            _row(
                "LOG",
                {"severity_text": "INFO"},
                value="x",
                scope={"name": "lib", "version": "2.0"},
                scope_attrs={"env": "prod"},
            )
        ]
        scope = build_log_documents(rows)[0]["resourceLogs"][0]["scopeLogs"][0]["scope"]
        assert scope["name"] == "lib"
        assert scope["version"] == "2.0"
        assert scope["attributes"][0]["key"] == "env"

    def test_name_only_scope_has_no_version_or_attributes(self):
        rows = [_row("LOG", {"severity_text": "INFO"}, value="x", scope={"name": "lib"})]
        scope = build_log_documents(rows)[0]["resourceLogs"][0]["scopeLogs"][0]["scope"]
        assert scope == {"name": "lib"}


class TestEncoding:
    def test_timestamp_is_quoted_nanoseconds(self):
        rows = [_row("LOG", {"severity_text": "INFO"}, value="x")]
        assert _log(rows)["timeUnixNano"] == "1750593600000000000"

    def test_hex_ids_pass_through(self):
        rows = [
            _row(
                "LOG",
                {"severity_text": "INFO"},
                value="x",
                trace={
                    "trace_id": "6992e9febf0b97f45b34a62e54936adb",
                    "span_id": "b4c28078330873a2",
                },
            )
        ]
        rec = _log(rows)
        assert rec["traceId"] == "6992e9febf0b97f45b34a62e54936adb"
        assert rec["spanId"] == "b4c28078330873a2"
