# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Shared helpers for golden-snapshot tests over Event Table fixtures.

Raw rows live in ``tests/fixtures/event_table/<name>.input.json`` exactly as
``SnowflakeIO.read_stream`` yields them *before* normalization: VARIANT/OBJECT
columns as JSON strings and TIMESTAMP columns as ISO-8601 strings. To feed them
through the production transform path we:

1. Convert the timestamp columns back to ``datetime`` (Snowpark returns these as
   ``datetime`` objects; ``to_unix_nano`` requires that type).
2. Run the row through the production ``_normalize_row`` so the same
   VARIANT-string coercion the pipeline uses is exercised.

Goldens (the routed OTLP output) live in ``tests/fixtures/golden/<name>.golden.json``.
Set ``UPDATE_GOLDEN=1`` to (re)generate them.
"""

from __future__ import annotations

import datetime as dt
import json
import os
from pathlib import Path
from typing import Any

from et2otlp.snowflake_io import _normalize_row

_FIXTURES = Path(__file__).parent / "fixtures"
_INPUT_DIR = _FIXTURES / "event_table"
_GOLDEN_DIR = _FIXTURES / "golden"

# Top-level TIMESTAMP_NTZ columns Snowpark returns as datetime objects.
_TS_COLUMNS = ("TIMESTAMP", "START_TIMESTAMP", "OBSERVED_TIMESTAMP")


def load_event_table_rows(name: str) -> list[dict[str, Any]]:
    """Load a raw fixture and normalize it like the pipeline would."""
    raw = json.loads((_INPUT_DIR / f"{name}.input.json").read_text())
    rows: list[dict[str, Any]] = []
    for record in raw:
        row = dict(record)
        for column in _TS_COLUMNS:
            value = row.get(column)
            if isinstance(value, str):
                row[column] = dt.datetime.fromisoformat(value)
        rows.append(_normalize_row(row))
    return rows


def check_golden(actual: Any, name: str) -> None:
    """Compare ``actual`` to the golden, or (re)write it when UPDATE_GOLDEN is set."""
    path = _GOLDEN_DIR / f"{name}.golden.json"
    if os.environ.get("UPDATE_GOLDEN"):
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(json.dumps(actual, indent=2, ensure_ascii=False) + "\n")
        return
    expected = json.loads(path.read_text())
    assert actual == expected
