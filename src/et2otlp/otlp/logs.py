# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Transform Event Table ``LOG`` rows into OTLP JSON log documents.

Each returned document is a complete OTLP ``LogsData`` payload shaped as
``{"resourceLogs": [...]}`` -- what the OTel collector kafkareceiver decodes with
``encoding: otlp_json``. Field mapping is driven by ``schemas/log.py``; grouping by
``_grouping.py``.

Input rows are plain dicts (column name -> Python value) with OBJECT/VARIANT columns
already parsed to dicts and TIMESTAMP columns as ``datetime`` (normalization lives in
``snowflake_io`` so this module stays pure and unit-testable).
"""

from __future__ import annotations

from typing import Any

from ._grouping import build_documents
from ._schema import SchemaContext, apply_specs, capture_unmapped
from .attributes import as_obj, col, to_any_value, to_key_values, to_unix_nano
from .drift import DEFAULT_DRIFT
from .schemas import log as schema


def _severity_number(record: dict[str, Any]) -> int | None:
    """Read the carried ``severity_number``; do not derive one from ``severity_text``
    (represent only what the row contains)."""
    number = record.get("severity_number")
    return int(number) if number is not None else None


def _log_record(row: dict[str, Any], ctx: SchemaContext) -> dict[str, Any]:
    record = as_obj(col(row, "RECORD"))
    rec: dict[str, Any] = {}
    apply_specs(schema.LOG_SPECS, record, rec)

    number = _severity_number(record)
    if number is not None:
        rec["severityNumber"] = number

    # A null VALUE is a present-but-null body; represent it as no body (OTLP has no
    # explicit null AnyValue) rather than fabricating an empty string.
    value = col(row, "VALUE")
    if value is not None:
        rec["body"] = to_any_value(value)

    time_nano = to_unix_nano(col(row, "TIMESTAMP"))
    if time_nano is not None:
        rec["timeUnixNano"] = time_nano
    observed_nano = to_unix_nano(col(row, "OBSERVED_TIMESTAMP"))
    if observed_nano is not None:
        rec["observedTimeUnixNano"] = observed_nano

    trace = as_obj(col(row, "TRACE"))
    if trace.get("trace_id"):
        rec["traceId"] = trace["trace_id"]
    if trace.get("span_id"):
        rec["spanId"] = trace["span_id"]

    attributes = to_key_values(as_obj(col(row, "RECORD_ATTRIBUTES")))
    attributes += capture_unmapped(
        record, schema.LOG_CONSUMED_KEYS, signal="logs", policy=ctx.policy, reporter=ctx.reporter
    )
    if attributes:
        rec["attributes"] = attributes
    return rec


def _build_logs(ctx: SchemaContext):
    def build(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [_log_record(row, ctx) for row in rows]

    return build


def build_log_documents(
    rows: list[dict[str, Any]], ctx: SchemaContext | None = None
) -> list[dict[str, Any]]:
    """Group LOG rows into OTLP documents, one per distinct resource."""
    ctx = ctx or SchemaContext(policy=DEFAULT_DRIFT, signal="logs")
    return build_documents(
        rows,
        resource_key="resourceLogs",
        scope_key="scopeLogs",
        items_key="logRecords",
        build_items=_build_logs(ctx),
    )
