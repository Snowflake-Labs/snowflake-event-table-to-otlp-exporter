# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Shared value encoders for the declarative schemas.

OTLP proto3 JSON encoding rules that matter here:

* 64-bit ints (int64/uint64/fixed64) are encoded as **strings**.
* 32-bit ints (int32/uint32) and floating-point (double/float) are encoded as
  **numbers**.
* Enum fields MUST be **integers** (not name strings), per the OTLP JSON spec.
"""

from __future__ import annotations

from typing import Any

# --- enum maps (event-table string -> OTLP integer) -------------------------

SPAN_KIND: dict[str, int] = {
    "SPAN_KIND_UNSPECIFIED": 0,
    "SPAN_KIND_INTERNAL": 1,
    "SPAN_KIND_SERVER": 2,
    "SPAN_KIND_CLIENT": 3,
    "SPAN_KIND_PRODUCER": 4,
    "SPAN_KIND_CONSUMER": 5,
}

STATUS_CODE: dict[str, int] = {
    "STATUS_CODE_UNSET": 0,
    "STATUS_CODE_OK": 1,
    "STATUS_CODE_ERROR": 2,
}

AGGREGATION_TEMPORALITY: dict[str, int] = {
    "unspecified": 0,
    "delta": 1,
    "cumulative": 2,
}


def span_kind(value: Any) -> int:
    return SPAN_KIND.get(str(value), 0)


def status_code(value: Any) -> int:
    return STATUS_CODE.get(str(value), 0)


def aggregation_temporality(value: Any) -> int:
    # Called only when the row carries the field. An unrecognized present value maps
    # to UNSPECIFIED (0) -- an honest "unknown", not a fabricated CUMULATIVE default.
    return AGGREGATION_TEMPORALITY.get(str(value).lower(), 0)


def int64_str(value: Any) -> str:
    """int64/uint64 -> decimal string (proto3 JSON int64 encoding)."""
    return str(int(value))


def uint64_str_list(value: Any) -> list[str]:
    """repeated uint64 -> list of decimal strings."""
    if not isinstance(value, (list, tuple)):
        return []
    return [str(int(v)) for v in value]


def double_list(value: Any) -> list[float]:
    """repeated double -> list of floats."""
    if not isinstance(value, (list, tuple)):
        return []
    return [float(v) for v in value]


def to_int(value: Any) -> int:
    """int32/uint32 (e.g. Flags, Scale) -> JSON number."""
    return int(value)


def nonzero_int(value: Any) -> int | None:
    """Dropped-count fields: emit the int, or None (omitted) when zero.

    Ingest omits ``dropped_*_count`` fields when they are 0; returning None
    lets ``omit_when_empty`` drop them.
    """
    i = int(value)
    return i if i != 0 else None


def to_bool(value: Any) -> bool:
    return bool(value)
