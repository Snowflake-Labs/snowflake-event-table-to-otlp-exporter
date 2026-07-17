# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Declarative schema for LOG and EVENT records (both map to the logs signal).

Last verified against live ingest behavior on 2026-07-17.

``severity_number`` is read from the record (with a text-derived fallback) and the
body/name are handled imperatively in ``logs.py`` / ``events.py`` because the body is
a polymorphic AnyValue and the event name becomes an attribute.
"""

from __future__ import annotations

from .._schema import FieldSpec

LOG_SPECS: list[FieldSpec] = [
    FieldSpec(("severity_text",), ("severityText",), str),
]

LOG_CONSUMED_KEYS: set[tuple[str, ...]] = {("severity_text",), ("severity_number",)}

EVENT_SPECS: list[FieldSpec] = [
    FieldSpec(("severity_text",), ("severityText",), str),
]

EVENT_CONSUMED_KEYS: set[tuple[str, ...]] = {
    ("severity_text",),
    ("severity_number",),
    ("name",),
}
