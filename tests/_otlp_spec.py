# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Validate et2otlp OTLP JSON output against the OTLP spec (test-only helper).

Two layers of validation, because no single off-the-shelf check covers OTLP JSON:

1. STRUCTURAL (via ``google.protobuf.json_format.ParseDict`` + opentelemetry-proto):
   catches wrong field names, bad nesting, wrong value types, and malformed
   int64-as-string values. This is the *standard* proto3 JSON mapping.

2. OTLP-JSON DEVIATIONS (custom checks): the standard proto3 JSON mapping differs
   from OTLP JSON in ways ParseDict is blind to. Per the OTLP spec
   (opentelemetry-proto/docs/specification.md, "JSON Protobuf Encoding"):
     * ``traceId``/``spanId`` are lowercase-hex, NOT base64. ParseDict decodes
       them as base64 -- a 32-hex-char id silently becomes 24 garbage bytes with
       no error -- so ParseDict neither requires nor validates the hex encoding.
       We check the hex format explicitly with a regex.
     * enum fields MUST be integers. ParseDict also accepts enum *name strings*,
       so we assert our known enum fields are ints.

There is deliberately NO hex->base64 shim here. Feeding raw hex ids to ParseDict
succeeds (hex chars are valid base64) even though it mis-decodes them; a shim
would only change the unchecked byte count, not add any validation. The regex
check below is what actually validates the OTLP hex encoding.

opentelemetry-proto is a dev-only dependency; the runtime transform code emits
plain dicts and never imports protobuf.
"""

from __future__ import annotations

import re
from typing import Any

from google.protobuf.json_format import ParseDict
from opentelemetry.proto.collector.logs.v1 import logs_service_pb2
from opentelemetry.proto.collector.metrics.v1 import metrics_service_pb2
from opentelemetry.proto.collector.trace.v1 import trace_service_pb2

# signal name -> (proto request type, top-level envelope key)
_REQUEST_TYPES: dict[str, tuple[Any, str]] = {
    "logs": (logs_service_pb2.ExportLogsServiceRequest, "resourceLogs"),
    "traces": (trace_service_pb2.ExportTraceServiceRequest, "resourceSpans"),
    "metrics": (metrics_service_pb2.ExportMetricsServiceRequest, "resourceMetrics"),
}

_TRACE_ID_RE = re.compile(r"^[0-9a-fA-F]{32}$")  # 16 bytes
_SPAN_ID_RE = re.compile(r"^[0-9a-fA-F]{16}$")  # 8 bytes

# Enum-valued fields that OTLP JSON requires to be integers (not name strings).
_INT_ENUM_FIELDS = frozenset({"kind", "code", "severityNumber", "aggregationTemporality", "flags"})


def _check_deviations(node: Any) -> None:
    """Recursively enforce the OTLP-JSON deviations ParseDict cannot see.

    Raises ``AssertionError`` on a malformed hex id or a non-integer enum value.
    """
    if isinstance(node, dict):
        for key, value in node.items():
            if key == "traceId":
                assert isinstance(value, str) and _TRACE_ID_RE.match(value), (
                    f"traceId must be 32 hex chars (16 bytes), got {value!r}"
                )
            elif key in ("spanId", "parentSpanId"):
                assert isinstance(value, str) and _SPAN_ID_RE.match(value), (
                    f"{key} must be 16 hex chars (8 bytes), got {value!r}"
                )
            elif key in _INT_ENUM_FIELDS:
                assert isinstance(value, int) and not isinstance(value, bool), (
                    f"enum field {key!r} must be an integer per OTLP JSON, got {value!r}"
                )
            _check_deviations(value)
    elif isinstance(node, list):
        for item in node:
            _check_deviations(item)


def assert_valid_otlp(document: dict[str, Any], signal: str) -> None:
    """Assert ``document`` is a spec-valid OTLP ``Export<Signal>ServiceRequest``.

    signal: one of ``"logs"``, ``"traces"``, ``"metrics"``. EVENT rows map to the
    logs signal, so pass ``"logs"`` for event documents.

    Raises ``google.protobuf.json_format.ParseError`` on a structural problem
    (unknown field, wrong type, bad nesting) or ``AssertionError`` on an OTLP-JSON
    deviation (malformed hex id, non-integer enum).
    """
    if signal not in _REQUEST_TYPES:
        raise ValueError(f"unknown signal {signal!r}; expected one of {sorted(_REQUEST_TYPES)}")
    request_type, envelope_key = _REQUEST_TYPES[signal]
    assert envelope_key in document, (
        f"{signal} document must have top-level {envelope_key!r} key, got keys {sorted(document)}"
    )

    # OTLP-JSON-specific checks first (these are the deviations ParseDict misses).
    _check_deviations(document)

    # Structural validation against the proto schema. ignore_unknown_fields is
    # False by default, so field-name typos and extra fields fail loudly.
    ParseDict(document, request_type())
