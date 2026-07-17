# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Transform Event Table ``SPAN`` and ``SPAN_EVENT`` rows into OTLP traces.

SPAN rows become OTLP Spans; SPAN_EVENT rows are nested into their parent span's
``events[]`` by correlating on ``TRACE.trace_id`` + ``TRACE.span_id`` within the
batch. A SPAN_EVENT whose parent SPAN is not in the batch still produces a minimal
span stub (traceId/spanId + the event) so no data is dropped.

Field mapping is driven by ``schemas/trace.py``; grouping by ``_grouping.py``.
Each returned document is ``{"resourceSpans": [<one resource>]}`` for the
``otlp_spans`` topic. Both record types MUST be passed together so nesting works.
"""

from __future__ import annotations

from typing import Any

from ._grouping import build_documents
from ._schema import SchemaContext, apply_specs, capture_unmapped
from .attributes import as_obj, col, to_key_values, to_unix_nano
from .drift import DEFAULT_DRIFT
from .schemas import trace as schema
from .schemas.encoders import status_code


def _apply_status(span: dict[str, Any], record: dict[str, Any]) -> None:
    """Map span status. Supports the dict shape ``{code, message}`` and a
    plain-string code (``"STATUS_CODE_ERROR"``)."""
    status = record.get("status")
    if isinstance(status, dict):
        code = status.get("code")
        message = status.get("message")
    elif status:
        code, message = status, None
    else:
        return
    if code is None:
        return
    out: dict[str, Any] = {"code": status_code(code)}
    if message:
        out["message"] = message
    span["status"] = out


def _build_link(link: dict[str, Any]) -> dict[str, Any]:
    out: dict[str, Any] = {}
    apply_specs(schema.SPAN_LINK_SPECS, link, out)
    attributes = to_key_values(as_obj(link.get("attributes")))
    if attributes:
        out["attributes"] = attributes
    return out


def _apply_span_fields(span: dict[str, Any], row: dict[str, Any], ctx: SchemaContext) -> None:
    record = as_obj(col(row, "RECORD"))
    apply_specs(schema.SPAN_SPECS, record, span)
    _apply_status(span, record)

    links = record.get("links")
    if isinstance(links, list) and links:
        span["links"] = [_build_link(as_obj(link)) for link in links]

    start = to_unix_nano(col(row, "START_TIMESTAMP"))
    if start is not None:
        span["startTimeUnixNano"] = start
    end = to_unix_nano(col(row, "TIMESTAMP"))
    if end is not None:
        span["endTimeUnixNano"] = end

    consumed = set(schema.SPAN_CONSUMED_KEYS)
    for spec in schema.SPAN_SPECS:
        consumed.add(spec.source)
    attributes = to_key_values(as_obj(col(row, "RECORD_ATTRIBUTES")))
    attributes += capture_unmapped(
        record, consumed, signal="traces", policy=ctx.policy, reporter=ctx.reporter
    )
    if attributes:
        span["attributes"] = attributes


def _span_event(row: dict[str, Any], ctx: SchemaContext) -> dict[str, Any]:
    record = as_obj(col(row, "RECORD"))
    event: dict[str, Any] = {}
    apply_specs(schema.SPAN_EVENT_SPECS, record, event)
    event.setdefault("name", "")
    ts = to_unix_nano(col(row, "TIMESTAMP"))
    if ts is not None:
        event["timeUnixNano"] = ts

    consumed = {spec.source for spec in schema.SPAN_EVENT_SPECS}
    attributes = to_key_values(as_obj(col(row, "RECORD_ATTRIBUTES")))
    attributes += capture_unmapped(
        record, consumed, signal="traces", policy=ctx.policy, reporter=ctx.reporter
    )
    if attributes:
        event["attributes"] = attributes
    return event


def _build_spans(ctx: SchemaContext):
    def build(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        spans: dict[str, dict[str, Any]] = {}
        for row in rows:
            trace = as_obj(col(row, "TRACE"))
            trace_id = trace.get("trace_id", "")
            span_id = trace.get("span_id", "")
            record_type = str(col(row, "RECORD_TYPE") or "").upper()
            key = f"{trace_id}:{span_id}"
            span = spans.setdefault(key, {"traceId": trace_id, "spanId": span_id})
            if record_type == "SPAN":
                _apply_span_fields(span, row, ctx)
            elif record_type == "SPAN_EVENT":
                span.setdefault("events", []).append(_span_event(row, ctx))
        return list(spans.values())

    return build


def build_trace_documents(
    rows: list[dict[str, Any]], ctx: SchemaContext | None = None
) -> list[dict[str, Any]]:
    """Group SPAN/SPAN_EVENT rows into OTLP documents, one per resource."""
    ctx = ctx or SchemaContext(policy=DEFAULT_DRIFT, signal="traces")
    return build_documents(
        rows,
        resource_key="resourceSpans",
        scope_key="scopeSpans",
        items_key="spans",
        build_items=_build_spans(ctx),
    )
