# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Shared OTLP proto-field coverage data (no ``test_`` prefix so pytest skips it).

Enumerates the OTLP messages we care about and classifies every proto field as
``EMITTED`` (the transform reproduces it) or an explicit reason for not producing
it. Consumed by ``test_proto_field_coverage.py`` to audit the transform *schema*
against the proto descriptors (does the code emit / classify every field?).

Keeping the ``importorskip`` and the maps here isolates the descriptor import so the
audit module shares one source of truth without triggering an import-time skip.
"""

from __future__ import annotations

import pytest

pytest.importorskip("opentelemetry.proto.trace.v1")

from opentelemetry.proto.common.v1 import common_pb2
from opentelemetry.proto.logs.v1 import logs_pb2
from opentelemetry.proto.metrics.v1 import metrics_pb2
from opentelemetry.proto.resource.v1 import resource_pb2
from opentelemetry.proto.trace.v1 import trace_pb2

EMITTED = "EMITTED"

# Reasons a proto field is intentionally not emitted.
DROPPED_ON_INGEST = "dropped-on-ingest"  # never written to the event table by Snowflake
NOT_IN_EVENT_TABLE = "not-in-event-table"  # proto field with no event-table representation
AS_ATTRIBUTE = "represented-as-attribute"  # carried as an OTLP attribute instead

ALLOWED_REASONS = frozenset({DROPPED_ON_INGEST, NOT_IN_EVENT_TABLE, AS_ATTRIBUTE})

# message -> {proto json field name -> EMITTED | reason}. Dropped-on-ingest entries
# are empirically verified against observed Snowflake ingest behavior.
COVERAGE: dict[str, dict[str, str]] = {
    "Resource": {
        "attributes": EMITTED,
        "droppedAttributesCount": DROPPED_ON_INGEST,
        "entityRefs": NOT_IN_EVENT_TABLE,
    },
    "InstrumentationScope": {
        "name": EMITTED,
        "version": EMITTED,
        "attributes": EMITTED,
        "droppedAttributesCount": DROPPED_ON_INGEST,
    },
    "Span": {
        "traceId": EMITTED,
        "spanId": EMITTED,
        "traceState": EMITTED,
        "parentSpanId": EMITTED,
        "flags": DROPPED_ON_INGEST,
        "name": EMITTED,
        "kind": EMITTED,
        "startTimeUnixNano": EMITTED,
        "endTimeUnixNano": EMITTED,
        "attributes": EMITTED,
        "droppedAttributesCount": EMITTED,
        "events": EMITTED,
        "droppedEventsCount": EMITTED,
        "links": EMITTED,
        "droppedLinksCount": EMITTED,
        "status": EMITTED,
    },
    "Span.Event": {
        "timeUnixNano": EMITTED,
        "name": EMITTED,
        "attributes": EMITTED,
        "droppedAttributesCount": EMITTED,
    },
    "Span.Link": {
        "traceId": EMITTED,
        "spanId": EMITTED,
        "traceState": EMITTED,
        "attributes": EMITTED,
        "droppedAttributesCount": EMITTED,
        "flags": DROPPED_ON_INGEST,
    },
    "Status": {"message": EMITTED, "code": EMITTED},
    "Metric": {
        "name": EMITTED,
        "description": EMITTED,
        "unit": EMITTED,
        "gauge": EMITTED,
        "sum": EMITTED,
        "histogram": EMITTED,
        "exponentialHistogram": EMITTED,
        "summary": EMITTED,
        "metadata": NOT_IN_EVENT_TABLE,
    },
    "Gauge": {"dataPoints": EMITTED},
    "Sum": {"dataPoints": EMITTED, "aggregationTemporality": EMITTED, "isMonotonic": EMITTED},
    "Histogram": {"dataPoints": EMITTED, "aggregationTemporality": EMITTED},
    "ExponentialHistogram": {"dataPoints": EMITTED, "aggregationTemporality": EMITTED},
    "Summary": {"dataPoints": EMITTED},
    "NumberDataPoint": {
        "attributes": EMITTED,
        "startTimeUnixNano": EMITTED,
        "timeUnixNano": EMITTED,
        "asDouble": EMITTED,
        "asInt": EMITTED,
        "exemplars": DROPPED_ON_INGEST,
        "flags": DROPPED_ON_INGEST,
    },
    "HistogramDataPoint": {
        "attributes": EMITTED,
        "startTimeUnixNano": EMITTED,
        "timeUnixNano": EMITTED,
        "count": EMITTED,
        "sum": EMITTED,
        "bucketCounts": EMITTED,
        "explicitBounds": EMITTED,
        "flags": EMITTED,
        "min": EMITTED,
        "max": EMITTED,
        "exemplars": DROPPED_ON_INGEST,
    },
    "ExponentialHistogramDataPoint": {
        "attributes": EMITTED,
        "startTimeUnixNano": EMITTED,
        "timeUnixNano": EMITTED,
        "count": EMITTED,
        "sum": EMITTED,
        "scale": EMITTED,
        "zeroCount": EMITTED,
        "positive": EMITTED,
        "negative": EMITTED,
        "flags": EMITTED,
        "min": EMITTED,
        "max": EMITTED,
        "zeroThreshold": EMITTED,
        "exemplars": DROPPED_ON_INGEST,
    },
    "ExponentialHistogramDataPoint.Buckets": {"offset": EMITTED, "bucketCounts": EMITTED},
    "SummaryDataPoint": {
        "attributes": EMITTED,
        "startTimeUnixNano": EMITTED,
        "timeUnixNano": EMITTED,
        "count": EMITTED,
        "sum": EMITTED,
        "quantileValues": EMITTED,
        "flags": EMITTED,
    },
    "SummaryDataPoint.ValueAtQuantile": {"quantile": EMITTED, "value": EMITTED},
    "LogRecord": {
        "timeUnixNano": EMITTED,
        "observedTimeUnixNano": EMITTED,
        "severityNumber": EMITTED,
        "severityText": EMITTED,
        "body": EMITTED,
        "attributes": EMITTED,
        "droppedAttributesCount": DROPPED_ON_INGEST,
        "flags": DROPPED_ON_INGEST,
        "traceId": EMITTED,
        "spanId": EMITTED,
        # EVENT records carry the event name as an ``event.name`` attribute rather
        # than the native LogRecord.eventName field.
        "eventName": AS_ATTRIBUTE,
    },
}

_MESSAGES = {
    "Resource": resource_pb2.Resource,
    "InstrumentationScope": common_pb2.InstrumentationScope,
    "Span": trace_pb2.Span,
    "Span.Event": trace_pb2.Span.Event,
    "Span.Link": trace_pb2.Span.Link,
    "Status": trace_pb2.Status,
    "Metric": metrics_pb2.Metric,
    "Gauge": metrics_pb2.Gauge,
    "Sum": metrics_pb2.Sum,
    "Histogram": metrics_pb2.Histogram,
    "ExponentialHistogram": metrics_pb2.ExponentialHistogram,
    "Summary": metrics_pb2.Summary,
    "NumberDataPoint": metrics_pb2.NumberDataPoint,
    "HistogramDataPoint": metrics_pb2.HistogramDataPoint,
    "ExponentialHistogramDataPoint": metrics_pb2.ExponentialHistogramDataPoint,
    "ExponentialHistogramDataPoint.Buckets": metrics_pb2.ExponentialHistogramDataPoint.Buckets,
    "SummaryDataPoint": metrics_pb2.SummaryDataPoint,
    "SummaryDataPoint.ValueAtQuantile": metrics_pb2.SummaryDataPoint.ValueAtQuantile,
    "LogRecord": logs_pb2.LogRecord,
}


def proto_fields(message) -> set[str]:
    return {f.json_name for f in message.DESCRIPTOR.fields}
