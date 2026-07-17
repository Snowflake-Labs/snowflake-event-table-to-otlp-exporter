#!/usr/bin/env python
# Copyright 2026 Snowflake Inc.
# SPDX-License-Identifier: Apache-2.0

"""Pull sample rows from a Snowflake Event Table and write them as test fixtures.

Each fixture is a JSON array of raw Snowpark rows (``Row.as_dict()``) for one
signal shape, saved as ``<name>.input.json``. The rows are captured *before*
``snowflake_io._normalize_row`` runs, so VARIANT/OBJECT columns stay as the JSON
*strings* Snowpark returns and TIMESTAMP columns are serialized as ISO-8601
strings. That makes each fixture a faithful "what the event table actually
returned" sample that a test loader can feed back through the normalization +
transform pipeline.

Usage:

    uv run python scripts/dump_event_table_fixtures.py \
        MY_DB.MY_SCHEMA.MY_EVENT_TABLE \
        --connection my_conn_name \
        --hours 48

Connection resolution mirrors the local runner: a ``connections.toml`` entry via
``--connection`` / ``ET2OTLP_SNOWFLAKE_CONNECTION_NAME``, or discrete
``ET2OTLP_SNOWFLAKE_*`` env vars (key-pair auth). An encrypted key's passphrase is
read from ``ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE_PWD`` and never stored on disk.
"""

from __future__ import annotations

import argparse
import datetime as dt
import json
import os
import re
import sys
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any

# Anchor the default output dir to the repo so it works from any cwd.
_REPO_ROOT = Path(__file__).resolve().parents[1]
_DEFAULT_OUTPUT_DIR = _REPO_ROOT / "tests" / "fixtures" / "event_table"

# A fully-qualified name is one or more identifiers joined by dots. Each part is
# either a bare identifier or a double-quoted identifier. Guards the interpolated
# table name (identifiers cannot be bound as SQL parameters).
_FQN_RE = re.compile(
    r'^(?:"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*)(?:\.(?:"[^"]+"|[A-Za-z_][A-Za-z0-9_$]*))*$'
)


@dataclass(frozen=True)
class FixtureSpec:
    """A single ``<name>.input.json`` fixture and how to select its rows."""

    name: str
    where: str
    limit: int = 1
    description: str = ""


# One fixture per RECORD_TYPE plus the metric/value variants that exercise
# distinct transform branches. The correlated SPAN + SPAN_EVENT pair is handled
# separately (see _dump_trace_pair) because it needs a two-step query.
DEFAULT_SPECS: tuple[FixtureSpec, ...] = (
    FixtureSpec("log", "RECORD_TYPE = 'LOG'", 1, "A LOG record (log message)."),
    FixtureSpec("event", "RECORD_TYPE = 'EVENT'", 1, "An EVENT record (lifecycle/refresh)."),
    FixtureSpec(
        "metric_gauge",
        "RECORD_TYPE = 'METRIC' AND RECORD:metric_type::string = 'gauge'",
        1,
        "A gauge METRIC record.",
    ),
    FixtureSpec(
        "metric_sum",
        "RECORD_TYPE = 'METRIC' AND RECORD:metric_type::string = 'sum'",
        1,
        "A sum METRIC record (has START_TIMESTAMP).",
    ),
    FixtureSpec(
        "metric_gauge_object_value",
        "RECORD_TYPE = 'METRIC' AND TYPEOF(VALUE) = 'OBJECT'",
        1,
        "A METRIC whose VALUE is a wrapped object (exercises _extract_numeric).",
    ),
    FixtureSpec("span", "RECORD_TYPE = 'SPAN'", 1, "A SPAN record."),
    FixtureSpec("span_event", "RECORD_TYPE = 'SPAN_EVENT'", 1, "A standalone SPAN_EVENT record."),
)

# The correlated pair fixture (SPAN + its SPAN_EVENT sharing trace_id/span_id).
_TRACE_PAIR_NAME = "trace_span_with_event"


def _say(msg: str) -> None:
    """Print a status line and flush immediately (queries can block for a while)."""
    print(msg, flush=True)


def _json_default(value: Any) -> Any:
    """Serialize non-JSON Snowpark values to a stable, round-trippable form."""
    if isinstance(value, dt.datetime):
        return value.isoformat()
    if isinstance(value, (dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, Decimal):
        # Preserve integers exactly; fall back to float for fractional values.
        return int(value) if value == value.to_integral_value() else float(value)
    if isinstance(value, (bytes, bytearray)):
        import base64

        return base64.b64encode(bytes(value)).decode("ascii")
    return str(value)


def _build_session(connection_name: str | None) -> Any:
    """Create a Snowpark Session (connections.toml or discrete env params).

    Mirrors ``entrypoints.local_runner._build_session`` so this tool authenticates
    exactly like the pipeline does.
    """
    from snowflake.snowpark import Session

    key_pwd = os.environ.get("ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE_PWD")
    conn_name = connection_name or os.environ.get("ET2OTLP_SNOWFLAKE_CONNECTION_NAME")

    if conn_name:
        builder = Session.builder.config("connection_name", conn_name)
        if key_pwd:
            builder = builder.config("private_key_file_pwd", key_pwd)
        return builder.create()

    params: dict[str, Any] = {
        "account": os.environ["ET2OTLP_SNOWFLAKE_ACCOUNT"],
        "user": os.environ["ET2OTLP_SNOWFLAKE_USER"],
        "authenticator": "SNOWFLAKE_JWT",
        "private_key_file": os.environ["ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE"],
    }
    if key_pwd:
        params["private_key_file_pwd"] = key_pwd
    for env_key, param in (
        ("ET2OTLP_SNOWFLAKE_ROLE", "role"),
        ("ET2OTLP_SNOWFLAKE_WAREHOUSE", "warehouse"),
        ("ET2OTLP_SNOWFLAKE_DATABASE", "database"),
        ("ET2OTLP_SNOWFLAKE_SCHEMA", "schema"),
    ):
        val = os.environ.get(env_key)
        if val:
            params[param] = val
    return Session.builder.configs(params).create()


def _session_context(session: Any) -> str:
    """Best-effort one-line summary of the active account/role/warehouse."""
    try:
        account = session.get_current_account()
        role = session.get_current_role()
        warehouse = session.get_current_warehouse()
        return f"account={account} role={role} warehouse={warehouse}"
    except Exception:  # pragma: no cover - informational only
        return "(session context unavailable)"


def _collect_rows(
    session: Any, query: str, params: list[Any] | None = None
) -> list[dict[str, Any]]:
    """Run a query and return raw ``Row.as_dict()`` dicts (VARIANTs as JSON str)."""
    rows = session.sql(query, params=params).collect() if params else session.sql(query).collect()
    return [r.as_dict() for r in rows]


def _write_fixture(rows: list[dict[str, Any]], path: Path, pretty: bool) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    indent = 2 if pretty else None
    text = json.dumps(rows, default=_json_default, indent=indent, sort_keys=False)
    path.write_text(text + "\n")


def _time_predicate(hours: int) -> str:
    """SQL predicate bounding rows to the last ``hours`` (0 = no bound).

    Uses ``SYSDATE()`` (TIMESTAMP_NTZ, UTC) to match the event table's
    TIMESTAMP_NTZ column and to prune partitions so scans stay cheap.
    """
    if hours <= 0:
        return "TRUE"
    return f"TIMESTAMP >= DATEADD('hour', -{int(hours)}, SYSDATE())"


def _dump_spec(
    session: Any, table: str, spec: FixtureSpec, out_dir: Path, pretty: bool, hours: int
) -> bool:
    query = (
        f"SELECT * FROM {table} "  # noqa: S608 - table validated as an identifier FQN
        f"WHERE ({spec.where}) AND {_time_predicate(hours)} "
        f"ORDER BY TIMESTAMP DESC "
        f"LIMIT {int(spec.limit)}"
    )
    _say(f"  [....] {spec.name}: querying ({spec.where}) ...")
    rows = _collect_rows(session, query)
    if not rows:
        _say(f"  [skip] {spec.name}: no rows matched ({spec.where})")
        return False
    path = out_dir / f"{spec.name}.input.json"
    _write_fixture(rows, path, pretty)
    _say(f"  [ok]   {spec.name}: {len(rows)} row(s) -> {path.relative_to(_REPO_ROOT)}")
    return True


def _dump_trace_pair(session: Any, table: str, out_dir: Path, pretty: bool, hours: int) -> bool:
    """Find a span that has both a SPAN row and a correlated SPAN_EVENT, dump both."""
    time_pred = _time_predicate(hours)
    locate = (
        f"SELECT TRACE:trace_id::string AS TID, TRACE:span_id::string AS SID "  # noqa: S608
        f"FROM {table} "
        f"WHERE RECORD_TYPE = 'SPAN_EVENT' AND TRACE:span_id IS NOT NULL AND {time_pred} "
        f"AND TRACE:span_id::string IN ("
        f"  SELECT TRACE:span_id::string FROM {table} "
        f"  WHERE RECORD_TYPE = 'SPAN' AND TRACE:span_id IS NOT NULL AND {time_pred}"
        f") "
        f"LIMIT 1"
    )
    _say(f"  [....] {_TRACE_PAIR_NAME}: locating a SPAN with a correlated SPAN_EVENT ...")
    located = _collect_rows(session, locate)
    if not located:
        _say(f"  [skip] {_TRACE_PAIR_NAME}: no SPAN with a correlated SPAN_EVENT found")
        return False

    tid = located[0].get("TID")
    sid = located[0].get("SID")
    fetch = (
        f"SELECT * FROM {table} "  # noqa: S608 - table validated; ids bound as params
        f"WHERE TRACE:trace_id::string = ? AND TRACE:span_id::string = ? "
        f"AND RECORD_TYPE IN ('SPAN', 'SPAN_EVENT') AND {time_pred} "
        f"ORDER BY RECORD_TYPE, TIMESTAMP"
    )
    _say(f"  [....] {_TRACE_PAIR_NAME}: fetching rows for span_id={sid} ...")
    rows = _collect_rows(session, fetch, params=[tid, sid])
    if not rows:
        _say(f"  [skip] {_TRACE_PAIR_NAME}: correlated rows disappeared between queries")
        return False
    path = out_dir / f"{_TRACE_PAIR_NAME}.input.json"
    _write_fixture(rows, path, pretty)
    _say(f"  [ok]   {_TRACE_PAIR_NAME}: {len(rows)} row(s) -> {path.relative_to(_REPO_ROOT)}")
    return True


def _parse_args(argv: list[str]) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Dump Snowflake Event Table sample rows as .input.json test fixtures.",
        formatter_class=argparse.RawDescriptionHelpFormatter,
    )
    parser.add_argument(
        "event_table",
        help="Fully-qualified event table name, e.g. MY_DB.MY_SCHEMA.MY_EVENT_TABLE",
    )
    parser.add_argument(
        "-c",
        "--connection",
        default=None,
        help=(
            "connections.toml connection name "
            "(else ET2OTLP_SNOWFLAKE_CONNECTION_NAME or env params)."
        ),
    )
    parser.add_argument(
        "-o",
        "--output-dir",
        type=Path,
        default=_DEFAULT_OUTPUT_DIR,
        help=(
            f"Directory for the fixtures (default: {_DEFAULT_OUTPUT_DIR.relative_to(_REPO_ROOT)})."
        ),
    )
    parser.add_argument(
        "--only",
        default=None,
        help="Comma-separated fixture names to dump (default: all). "
        f"Available: {', '.join([s.name for s in DEFAULT_SPECS] + [_TRACE_PAIR_NAME])}.",
    )
    parser.add_argument(
        "--limit",
        type=int,
        default=None,
        help="Override the per-fixture row limit (default: each spec's own limit, usually 1).",
    )
    parser.add_argument(
        "--hours",
        type=int,
        default=48,
        help=(
            "Only consider rows from the last N hours (UTC). Use 0 for no time bound. Default: 48."
        ),
    )
    parser.add_argument(
        "--compact",
        action="store_true",
        help="Write compact JSON (default: pretty-printed with 2-space indent).",
    )
    return parser.parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    args = _parse_args(sys.argv[1:] if argv is None else argv)

    table = args.event_table
    if not _FQN_RE.match(table):
        print(f"error: {table!r} is not a valid fully-qualified identifier", file=sys.stderr)
        return 2

    wanted: set[str] | None = None
    if args.only:
        wanted = {name.strip() for name in args.only.split(",") if name.strip()}

    specs = DEFAULT_SPECS
    if args.limit is not None:
        specs = tuple(FixtureSpec(s.name, s.where, args.limit, s.description) for s in specs)

    pretty = not args.compact
    out_dir = args.output_dir

    _say("Connecting to Snowflake (a browser window may open to authenticate) ...")
    session = _build_session(args.connection)
    _say(f"Connected. {_session_context(session)}")
    _say(f"Reading {table} -> writing fixtures to {out_dir}")
    window = f"last {args.hours}h (UTC)" if args.hours > 0 else "no time bound"
    _say(f"Time window: {window}")
    _say("(each fixture runs a separate query; the first one may need to resume a warehouse)")

    written = 0
    try:
        for spec in specs:
            if wanted is not None and spec.name not in wanted:
                continue
            if _dump_spec(session, table, spec, out_dir, pretty, args.hours):
                written += 1
        if wanted is None or _TRACE_PAIR_NAME in wanted:
            if _dump_trace_pair(session, table, out_dir, pretty, args.hours):
                written += 1
    finally:
        _say("Closing session ...")
        try:
            session.close()
        except Exception:  # pragma: no cover - shutdown path
            pass

    _say(f"Done: wrote {written} fixture file(s) to {out_dir}")
    return 0 if written else 1


if __name__ == "__main__":
    sys.exit(main())
