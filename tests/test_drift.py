# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Runtime schema-drift handling.

Field-level drift (a new key in a known record type) must be lossless by default
(captured to attributes); signal-level drift (a new RECORD_TYPE) is skipped but
counted/logged. ``strict`` mode turns field drift into a hard error.
"""

from __future__ import annotations

import datetime as dt

import pytest

from et2otlp.otlp._schema import SchemaContext
from et2otlp.otlp.drift import DriftPolicy, DriftReporter, UnknownFieldError
from et2otlp.otlp.metrics import build_metric_documents
from et2otlp.otlp.router import route

TS = dt.datetime(2025, 6, 22, 12, 0, 0)


def _metric_row(record, value=1):
    return {
        "TIMESTAMP": TS,
        "START_TIMESTAMP": TS,
        "OBSERVED_TIMESTAMP": TS,
        "RECORD_TYPE": "METRIC",
        "RECORD": record,
        "RECORD_ATTRIBUTES": {},
        "RESOURCE_ATTRIBUTES": {"snow.database.name": "DB"},
        "SCOPE": {},
        "SCOPE_ATTRIBUTES": None,
        "TRACE": None,
        "VALUE": value,
    }


def _datapoint(rows, ctx=None):
    doc = build_metric_documents(rows, ctx)
    return doc[0]["resourceMetrics"][0]["scopeMetrics"][0]["metrics"][0]["gauge"]["dataPoints"][0]


class TestUnknownFieldCapture:
    def test_unknown_field_captured_to_attributes(self):
        record = {
            "metric": {"name": "m"},
            "metric_type": "gauge",
            "value_type": "INT",
            "brand_new_key": "surprise",
        }
        dp = _datapoint([_metric_row(record)])
        attrs = {a["key"]: a["value"] for a in dp["attributes"]}
        assert attrs["et2otlp.unmapped.brand_new_key"] == {"stringValue": "surprise"}

    def test_nested_unknown_field_captured_with_dotted_path(self):
        record = {
            "metric": {"name": "m", "mystery": "z"},
            "metric_type": "gauge",
            "value_type": "INT",
        }
        dp = _datapoint([_metric_row(record)])
        attrs = {a["key"]: a["value"] for a in dp["attributes"]}
        assert attrs["et2otlp.unmapped.metric.mystery"] == {"stringValue": "z"}

    def test_known_fields_not_captured(self):
        record = {
            "metric": {"name": "m", "unit": "s", "description": "d"},
            "metric_type": "gauge",
            "value_type": "INT",
        }
        dp = _datapoint([_metric_row(record)])
        # metric_type/value_type are consumed discriminators, not "unknown".
        assert "attributes" not in dp

    def test_reporter_counts_unknown_field(self):
        record = {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "INT", "weird": 1}
        reporter = DriftReporter()
        ctx = SchemaContext(policy=DriftPolicy(), reporter=reporter, signal="metrics")
        _datapoint([_metric_row(record)], ctx)
        assert reporter.field_counts[("metrics", "weird")] == 1

    def test_strict_mode_raises(self):
        record = {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "INT", "weird": 1}
        ctx = SchemaContext(policy=DriftPolicy(strict=True), signal="metrics")
        with pytest.raises(UnknownFieldError):
            _datapoint([_metric_row(record)], ctx)

    def test_capture_disabled_no_attribute_but_counts(self):
        record = {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "INT", "weird": 1}
        reporter = DriftReporter()
        ctx = SchemaContext(policy=DriftPolicy(capture=False), reporter=reporter, signal="metrics")
        dp = _datapoint([_metric_row(record)], ctx)
        assert "attributes" not in dp
        assert reporter.field_counts[("metrics", "weird")] == 1

    def test_raw_mode_attaches_full_record(self):
        record = {"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "INT", "weird": 1}
        ctx = SchemaContext(policy=DriftPolicy(raw=True), signal="metrics")
        dp = _datapoint([_metric_row(record)], ctx)
        keys = {a["key"] for a in dp["attributes"]}
        assert "et2otlp.record.raw" in keys


class TestUnknownRecordType:
    def test_unknown_record_type_skipped_and_counted(self):
        rows = [
            {
                "RECORD_TYPE": "PROFILE",
                "RECORD": {},
                "RESOURCE_ATTRIBUTES": {},
                "SCOPE": {},
                "TIMESTAMP": TS,
            }
        ]
        result = route(rows)
        assert result.documents == []
        assert result.skipped_by_type["PROFILE"] == 1
        assert result.reporter.record_type_counts["PROFILE"] == 1

    def test_known_and_unknown_mixed(self):
        rows = [
            _metric_row({"metric": {"name": "m"}, "metric_type": "gauge", "value_type": "INT"}),
            {
                "RECORD_TYPE": "PROFILE",
                "RECORD": {},
                "RESOURCE_ATTRIBUTES": {},
                "SCOPE": {},
                "TIMESTAMP": TS,
            },
        ]
        result = route(rows)
        assert result.processed_by_type["METRIC"] == 1
        assert result.skipped_by_type["PROFILE"] == 1
        assert len(result.documents) == 1
