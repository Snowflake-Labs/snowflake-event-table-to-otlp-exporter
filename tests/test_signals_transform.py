# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

import datetime as dt

from et2otlp.otlp.events import build_event_documents
from et2otlp.otlp.metrics import build_metric_documents
from et2otlp.otlp.traces import build_trace_documents

TS = dt.datetime(2025, 6, 22, 12, 0, 0)
START = dt.datetime(2025, 6, 22, 11, 59, 59)


def _base(record_type, record, value=None, trace=None, ra=None):
    return {
        "TIMESTAMP": TS,
        "START_TIMESTAMP": START,
        "OBSERVED_TIMESTAMP": TS,
        "RECORD_TYPE": record_type,
        "RECORD": record,
        "RECORD_ATTRIBUTES": ra or {},
        "RESOURCE_ATTRIBUTES": {"snow.database.name": "DB"},
        "SCOPE": {},
        "TRACE": trace,
        "VALUE": value,
    }


class TestTraces:
    def test_span_event_nested_into_parent_span(self):
        trace = {"trace_id": "abc", "span_id": "def"}
        rows = [
            _base(
                "SPAN",
                {"name": "myproc", "kind": "SPAN_KIND_INTERNAL", "status": "STATUS_CODE_UNSET"},
                trace=trace,
                ra={"db.query.text": "SELECT 1"},
            ),
            _base("SPAN_EVENT", {"name": "checkpoint"}, trace=trace, ra={"mykey": "v"}),
        ]
        docs = build_trace_documents(rows)
        assert len(docs) == 1
        spans = docs[0]["resourceSpans"][0]["scopeSpans"][0]["spans"]
        assert len(spans) == 1  # event folded into the span
        span = spans[0]
        assert span["traceId"] == "abc"
        assert span["spanId"] == "def"
        assert span["name"] == "myproc"
        assert span["kind"] == 1
        assert span["startTimeUnixNano"] == "1750593599000000000"
        assert span["endTimeUnixNano"] == "1750593600000000000"
        assert span["events"][0]["name"] == "checkpoint"
        assert span["events"][0]["attributes"][0]["key"] == "mykey"

    def test_error_status_maps_to_code_2(self):
        rows = [
            _base(
                "SPAN",
                {"name": "p", "status": "STATUS_CODE_ERROR"},
                trace={"trace_id": "t", "span_id": "s"},
            )
        ]
        span = build_trace_documents(rows)[0]["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
        assert span["status"] == {"code": 2}

    def test_orphan_span_event_creates_stub(self):
        rows = [_base("SPAN_EVENT", {"name": "orphan"}, trace={"trace_id": "t", "span_id": "s"})]
        span = build_trace_documents(rows)[0]["resourceSpans"][0]["scopeSpans"][0]["spans"][0]
        assert span["spanId"] == "s"
        assert span["events"][0]["name"] == "orphan"
        assert "name" not in span  # no SPAN row to name it


class TestMetrics:
    def test_gauge_int_point(self):
        rows = [
            _base(
                "METRIC",
                {
                    "metric": {"name": "process.memory.usage", "unit": "bytes"},
                    "metric_type": "gauge",
                    "value_type": "INT",
                },
                value=1024,
            )
        ]
        metric = build_metric_documents(rows)[0]["resourceMetrics"][0]["scopeMetrics"][0][
            "metrics"
        ][0]
        assert metric["name"] == "process.memory.usage"
        assert metric["unit"] == "bytes"
        assert metric["gauge"]["dataPoints"][0]["asInt"] == "1024"
        assert metric["gauge"]["dataPoints"][0]["timeUnixNano"] == "1750593600000000000"

    def test_sum_double_point_has_start_and_temporality(self):
        rows = [
            _base(
                "METRIC",
                {
                    "metric": {"name": "process.cpu.utilization", "unit": "1"},
                    "metric_type": "sum",
                    "value_type": "DOUBLE",
                },
                value=0.42,
            )
        ]
        metric = build_metric_documents(rows)[0]["resourceMetrics"][0]["scopeMetrics"][0][
            "metrics"
        ][0]
        dp = metric["sum"]["dataPoints"][0]
        assert dp["asDouble"] == 0.42
        assert dp["startTimeUnixNano"] == "1750593599000000000"
        # RECORD omits aggregation_temporality / is_monotonic -> they are NOT emitted
        # (no fabricated OTLP/SDK default).
        assert "aggregationTemporality" not in metric["sum"]
        assert "isMonotonic" not in metric["sum"]

    def test_sum_reads_aggregation_temporality_and_is_monotonic_from_record(self):
        rows = [
            _base(
                "METRIC",
                {
                    "metric": {"name": "otelcol_exporter_bytes_total", "unit": "bytes"},
                    "metric_type": "sum",
                    "value_type": "DOUBLE",
                    "aggregation_temporality": "cumulative",
                    "is_monotonic": True,
                },
                value=1234.0,
            )
        ]
        metric = build_metric_documents(rows)[0]["resourceMetrics"][0]["scopeMetrics"][0][
            "metrics"
        ][0]
        assert metric["sum"]["aggregationTemporality"] == 2
        assert metric["sum"]["isMonotonic"] is True

    def test_sum_delta_temporality(self):
        rows = [
            _base(
                "METRIC",
                {
                    "metric": {"name": "some.delta.counter", "unit": "1"},
                    "metric_type": "sum",
                    "value_type": "INT",
                    "aggregation_temporality": "delta",
                    "is_monotonic": False,
                },
                value=7,
            )
        ]
        metric = build_metric_documents(rows)[0]["resourceMetrics"][0]["scopeMetrics"][0][
            "metrics"
        ][0]
        assert metric["sum"]["aggregationTemporality"] == 1  # DELTA
        assert metric["sum"]["isMonotonic"] is False

    def test_same_metric_name_accumulates_points(self):
        rows = [
            _base(
                "METRIC",
                {"metric": {"name": "m", "unit": "1"}, "metric_type": "gauge", "value_type": "INT"},
                value=1,
            ),
            _base(
                "METRIC",
                {"metric": {"name": "m", "unit": "1"}, "metric_type": "gauge", "value_type": "INT"},
                value=2,
            ),
        ]
        metrics = build_metric_documents(rows)[0]["resourceMetrics"][0]["scopeMetrics"][0][
            "metrics"
        ]
        assert len(metrics) == 1
        assert len(metrics[0]["gauge"]["dataPoints"]) == 2


class TestEvents:
    def test_event_maps_to_log_with_name_attribute(self):
        rows = [
            _base(
                "EVENT",
                {"name": "iceberg_auto_refresh", "severity_text": "ERROR", "severity_number": 17},
                value={"snapshot_state": "errored"},
                ra={"snow.snapshot.id": 123},
            )
        ]
        rec = build_event_documents(rows)[0]["resourceLogs"][0]["scopeLogs"][0]["logRecords"][0]
        assert rec["severityText"] == "ERROR"
        assert rec["severityNumber"] == 17
        # VALUE object becomes a kvlist body
        assert "kvlistValue" in rec["body"]
        attr_keys = {a["key"] for a in rec["attributes"]}
        assert "event.name" in attr_keys
        assert "snow.snapshot.id" in attr_keys
