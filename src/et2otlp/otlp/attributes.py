# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Helpers to convert Snowflake OBJECT/VARIANT values and timestamps into the
OTLP JSON encoding used by the OTel collector's kafkareceiver.

OTLP JSON is the proto3 JSON mapping of the OTLP protobufs. The parts that
matter here:

* Attributes are ``KeyValue`` objects ``{"key": str, "value": <AnyValue>}``.
* ``AnyValue`` is a *oneof*: exactly one of ``stringValue`` / ``boolValue`` /
  ``intValue`` / ``doubleValue`` / ``arrayValue`` / ``kvlistValue`` /
  ``bytesValue``.
* 64-bit ints (``intValue``) and all ``*UnixNano`` fields are encoded as
  **strings** in proto3 JSON.
* ``trace_id`` / ``span_id`` are encoded as **lowercase hex** strings (a
  special case in the OTLP JSON spec, not base64). Snowflake's TRACE column
  already stores them as hex, so they pass through.
"""

from __future__ import annotations

import datetime as _dt
import json
from typing import Any

_NANOS_PER_SECOND = 1_000_000_000


def col(row: dict[str, Any], name: str) -> Any:
    """Case-tolerant column access (Snowflake returns UPPER by default)."""
    if name in row:
        return row[name]
    upper = name.upper()
    if upper in row:
        return row[upper]
    lower = name.lower()
    if lower in row:
        return row[lower]
    return None


def as_obj(value: Any) -> dict[str, Any]:
    """Coerce an OBJECT column to a dict (accepts dict or JSON string)."""
    if value is None:
        return {}
    if isinstance(value, dict):
        return value
    if isinstance(value, str):
        try:
            parsed = json.loads(value)
            return parsed if isinstance(parsed, dict) else {}
        except json.JSONDecodeError:
            return {}
    return {}


def to_unix_nano(value: Any) -> str | None:
    """Convert a Snowflake TIMESTAMP_NTZ (UTC) to OTLP nanoseconds-since-epoch.

    Returns the value as a **string** (proto3 JSON int64 encoding) or ``None``
    if the input is ``None``. Snowpark returns TIMESTAMP_NTZ as a naive
    ``datetime`` whose wall-clock is UTC (per the event-table docs), so we treat
    naive datetimes as UTC. Microsecond precision is preserved exactly without
    float rounding.
    """
    if value is None:
        return None
    if not isinstance(value, _dt.datetime):
        raise TypeError(f"Expected datetime for timestamp, got {type(value).__name__}")
    if value.tzinfo is None:
        value = value.replace(tzinfo=_dt.timezone.utc)
    epoch = _dt.datetime(1970, 1, 1, tzinfo=_dt.timezone.utc)
    delta = value - epoch
    seconds = delta.days * 86_400 + delta.seconds
    nanos = seconds * _NANOS_PER_SECOND + delta.microseconds * 1_000
    return str(nanos)


def to_any_value(value: Any) -> dict[str, Any]:
    """Convert a Python/Snowflake value to an OTLP ``AnyValue`` dict.

    Order matters: ``bool`` is a subclass of ``int`` in Python and MUST be
    checked first, otherwise ``True`` would serialize as ``intValue``.
    """
    if value is None:
        # OTLP has no explicit null AnyValue; represent as empty string value.
        return {"stringValue": ""}
    if isinstance(value, bool):
        return {"boolValue": value}
    if isinstance(value, int):
        return {"intValue": str(value)}  # int64 as string
    if isinstance(value, float):
        return {"doubleValue": value}
    if isinstance(value, str):
        return {"stringValue": value}
    if isinstance(value, bytes):
        import base64

        return {"bytesValue": base64.b64encode(value).decode("ascii")}
    if isinstance(value, dict):
        return {"kvlistValue": {"values": to_key_values(value)}}
    if isinstance(value, (list, tuple)):
        return {"arrayValue": {"values": [to_any_value(v) for v in value]}}
    # Fallback: stringify unknown types (e.g. Decimal, datetime in attributes).
    return {"stringValue": str(value)}


def to_key_values(obj: dict[str, Any] | None) -> list[dict[str, Any]]:
    """Convert a Snowflake OBJECT (dict) to an OTLP ``KeyValue`` list.

    Keys are stringified; ``None`` values are omitted entirely (rather than
    emitted as empty strings) so absent attributes don't pollute the payload.
    """
    if not obj:
        return []
    out: list[dict[str, Any]] = []
    for key, val in obj.items():
        if val is None:
            continue
        out.append({"key": str(key), "value": to_any_value(val)})
    return out


def scope_object(
    scope: dict[str, Any], scope_attributes: dict[str, Any] | None = None
) -> dict[str, Any]:
    """Build an OTLP InstrumentationScope dict from the SCOPE / SCOPE_ATTRIBUTES columns.

    The event table stores the scope ``name``/``version`` in the SCOPE column and the
    scope's attributes in a separate SCOPE_ATTRIBUTES column; both map into the OTLP
    ``InstrumentationScope`` message (``name``, ``version``, ``attributes``). Empty
    parts are omitted so a name-only scope stays ``{"name": ...}``.
    """
    out: dict[str, Any] = {}
    name = scope.get("name")
    if name:
        out["name"] = name
    version = scope.get("version")
    if version:
        out["version"] = version
    attributes = to_key_values(scope_attributes)
    if attributes:
        out["attributes"] = attributes
    return out
