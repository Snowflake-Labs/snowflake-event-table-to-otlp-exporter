# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Transform Event Table ``EVENT`` rows (Iceberg auto-refresh, Native App lifecycle,
log events) into OTLP logs.

EVENT records map onto the logs data model: RECORD carries ``name`` and
``severity_text``/``severity_number``; VALUE is the event body. We emit one
LogRecord per row with the event name as an ``event.name`` attribute and VALUE as an
AnyValue body. Output is ``{"resourceLogs": [...]}`` so EVENT and LOG share the
``otlp_logs`` topic. Field mapping is driven by ``schemas/log.py``.
"""

from __future__ import annotations

from typing import Any

from ._grouping import build_documents
from ._schema import SchemaContext, apply_specs, capture_unmapped
from .attributes import as_obj, col, to_any_value, to_key_values, to_unix_nano
from .drift import DEFAULT_DRIFT
from .schemas import log as schema


def _severity_number(record: dict[str, Any]) -> int | None:
    """Read the carried ``severity_number`` only; never derive from ``severity_text``."""
    number = record.get("severity_number")
    return int(number) if number is not None else None


def _event_record(row: dict[str, Any], ctx: SchemaContext) -> dict[str, Any]:
    record = as_obj(col(row, "RECORD"))
    rec: dict[str, Any] = {}
    apply_specs(schema.EVENT_SPECS, record, rec)

    number = _severity_number(record)
    if number is not None:
        rec["severityNumber"] = number

    ts = to_unix_nano(col(row, "TIMESTAMP"))
    if ts is not None:
        rec["timeUnixNano"] = ts
        rec["observedTimeUnixNano"] = ts

    value = col(row, "VALUE")
    if value is not None:
        rec["body"] = to_any_value(value)

    attrs = as_obj(col(row, "RECORD_ATTRIBUTES"))
    name = record.get("name")
    if name:
        attrs = {**attrs, "event.name": name}
    attributes = to_key_values(attrs)
    attributes += capture_unmapped(
        record, schema.EVENT_CONSUMED_KEYS, signal="logs", policy=ctx.policy, reporter=ctx.reporter
    )
    if attributes:
        rec["attributes"] = attributes
    return rec


def _build_events(ctx: SchemaContext):
    def build(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return [_event_record(row, ctx) for row in rows]

    return build


def build_event_documents(
    rows: list[dict[str, Any]], ctx: SchemaContext | None = None
) -> list[dict[str, Any]]:
    """Group EVENT rows into OTLP log documents, one per resource."""
    ctx = ctx or SchemaContext(policy=DEFAULT_DRIFT, signal="logs")
    return build_documents(
        rows,
        resource_key="resourceLogs",
        scope_key="scopeLogs",
        items_key="logRecords",
        build_items=_build_events(ctx),
    )
