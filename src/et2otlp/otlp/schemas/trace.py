# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Declarative schema for SPAN and SPAN_EVENT records.

Last verified against live ingest behavior on 2026-07-17.

``status`` (dict ``{code, message}``) and ``links[]`` are handled imperatively in
``traces.py`` because status may also appear as a plain-string code and links are a
repeated sub-message; everything else is a plain field move.
"""

from __future__ import annotations

from .._schema import FieldSpec
from . import encoders as enc

SPAN_SPECS: list[FieldSpec] = [
    FieldSpec(("name",), ("name",), str),
    FieldSpec(("kind",), ("kind",), enc.span_kind),
    FieldSpec(("parent_span_id",), ("parentSpanId",), str),
    FieldSpec(("trace_state",), ("traceState",), str),
    FieldSpec(("dropped_attributes_count",), ("droppedAttributesCount",), enc.nonzero_int),
    FieldSpec(("dropped_events_count",), ("droppedEventsCount",), enc.nonzero_int),
    FieldSpec(("dropped_links_count",), ("droppedLinksCount",), enc.nonzero_int),
]

# Consumed outside SPAN_SPECS (handled imperatively).
SPAN_CONSUMED_KEYS: set[tuple[str, ...]] = {("status",), ("links",)}

SPAN_LINK_SPECS: list[FieldSpec] = [
    FieldSpec(("trace_id",), ("traceId",), str),
    FieldSpec(("span_id",), ("spanId",), str),
    FieldSpec(("trace_state",), ("traceState",), str),
    FieldSpec(("dropped_attributes_count",), ("droppedAttributesCount",), enc.nonzero_int),
]

SPAN_EVENT_SPECS: list[FieldSpec] = [
    FieldSpec(("name",), ("name",), str),
    FieldSpec(("dropped_attributes_count",), ("droppedAttributesCount",), enc.nonzero_int),
]
