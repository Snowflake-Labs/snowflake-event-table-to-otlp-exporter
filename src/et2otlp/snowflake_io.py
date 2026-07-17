# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Snowflake access for the scheduled-task pipeline.

Wraps a Snowpark ``Session`` behind a small interface so the pipeline can be
unit-tested with a fake. All object names are used as fully-qualified
identifiers (the Snowpark handler contract forbids ``USE DATABASE/SCHEMA``).

Stream semantics (why this shape):
* ``SELECT * FROM <stream>`` reads the delta but does NOT advance the offset.
* The offset only advances when the stream is consumed by DML in a committed
  transaction. ``advance_offset`` issues that DML; ``pipeline`` commits only
  after Kafka delivery succeeds -> at-least-once.
* Within one transaction the stream shows a stable snapshot, so the read and
  the consuming COUNT(*) see identical rows.
"""

from __future__ import annotations

import json
from typing import Any

from ._identifiers import require_fqn

# Event Table semi-structured columns to coerce from JSON text to dict.
_OBJECT_COLUMNS = (
    "TRACE",
    "RESOURCE",
    "RESOURCE_ATTRIBUTES",
    "SCOPE",
    "SCOPE_ATTRIBUTES",
    "RECORD",
    "RECORD_ATTRIBUTES",
)


def _coerce_object(value: Any) -> Any:
    """Parse a semi-structured column (Snowpark returns VARIANT/OBJECT as str)."""
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def _coerce_value(value: Any) -> Any:
    """Unwrap the VARIANT VALUE column.

    Snowpark returns a VARIANT string as its JSON text (e.g. a stored string
    ``hello`` comes back as ``'"hello"'``). Parse it so scalars/objects surface
    naturally; leave non-JSON text as-is.
    """
    if isinstance(value, str):
        try:
            return json.loads(value)
        except json.JSONDecodeError:
            return value
    return value


def _normalize_row(row_dict: dict[str, Any]) -> dict[str, Any]:
    out = dict(row_dict)
    for col in _OBJECT_COLUMNS:
        if col in out:
            out[col] = _coerce_object(out[col])
    if "VALUE" in out:
        out["VALUE"] = _coerce_value(out["VALUE"])
    return out


class SnowflakeIO:
    """Thin Snowpark session wrapper used by ``pipeline.run_once``."""

    def __init__(self, session: Any) -> None:
        self._session = session

    def stream_has_data(self, stream: str) -> bool:
        stream = require_fqn(stream, kind="stream")
        rows = self._session.sql(f"SELECT SYSTEM$STREAM_HAS_DATA('{stream}') AS HAS_DATA").collect()
        if not rows:
            return False
        value = rows[0][0]
        if isinstance(value, str):
            return value.strip().lower() == "true"
        return bool(value)

    def read_stream(self, stream: str) -> list[dict[str, Any]]:
        stream = require_fqn(stream, kind="stream")
        rows = self._session.sql(f"SELECT * FROM {stream}").collect()  # noqa: S608 - FQN validated
        return [_normalize_row(r.as_dict()) for r in rows]

    def advance_offset(self, stream: str, audit_table: str) -> None:
        """Consume the stream via DML so the offset advances on COMMIT.

        Inserts exactly one audit row (COUNT(*) aggregates even when empty) that
        references the stream, which is what advances the offset.
        """
        stream = require_fqn(stream, kind="stream")
        audit_table = require_fqn(audit_table, kind="audit table")
        self._session.sql(
            f"INSERT INTO {audit_table} (BATCH_TS, RECORD_COUNT) "  # noqa: S608 - FQNs validated
            f"SELECT CURRENT_TIMESTAMP(), COUNT(*) FROM {stream}"
        ).collect()

    def begin(self) -> None:
        self._session.sql("BEGIN").collect()

    def commit(self) -> None:
        self._session.sql("COMMIT").collect()

    def rollback(self) -> None:
        self._session.sql("ROLLBACK").collect()
