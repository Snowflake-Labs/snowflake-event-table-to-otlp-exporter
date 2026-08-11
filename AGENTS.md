<!--
Copyright 2026 Snowflake Inc.
SPDX-License-Identifier: Apache-2.0
-->

# et2otlp

Streams Snowflake Event Table rows to Kafka as OTLP JSON for an OTel collector
kafkareceiver (encoding=otlp_json). Pattern: Task + Stream + WHEN
SYSTEM$STREAM_HAS_DATA + Snowpark Kafka Producer. Core (`pipeline.run_once`)
runs unchanged locally (venv/container poll loop) and as a Snowpark stored procedure.

## Commands

- **Install:** `uv sync`
- **Test:** `uv run pytest`
- **Single test:** `uv run pytest tests/path/to_test.py::test_name -x`
- **Lint:** `uv run ruff check src tests`
- **Format:** `uv run ruff format src tests`
- **Run locally:** `uv run et2otlp-local`
- **Check Snowflake channel pins:** `uv run dev/scripts/check_snowflake_channel_versions.py`

## Code style

- Line length: 100 characters
- Target: Python 3.11
- Linter and formatter: ruff (no mypy configured)

## Architecture

- `src/et2otlp/pipeline.py` — transaction-scoped offset advance (gate → BEGIN
  → read → route → produce → advance → COMMIT; ROLLBACK on failure). Delivers via
  the `Sink` protocol, so the core is backend-neutral (not tied to Kafka).
- `src/et2otlp/snowflake_io.py` — reads the stream and `_normalize_row` (parses the
  VARIANT/OBJECT columns and timestamp types that Snowpark returns).
- `src/et2otlp/otlp/` — pure dict transforms (no OTel SDK, no protobuf at runtime).
  Reassembles the OTLP envelope from flattened event table columns. It is
  **schema-driven**: `otlp/schemas/{log,metric,trace}.py` are declarative
  `FieldSpec` maps (plain data); `otlp/_schema.py` is the mapping engine that walks
  them (and reports unmapped source keys for drift); `otlp/_grouping.py` does the
  resource → scope → item structural grouping; `otlp/router.py` groups rows by
  *signal* (logs←LOG+EVENT, traces←SPAN+SPAN_EVENT, metrics←METRIC) and emits
  per-signal documents; `otlp/drift.py` is the unmapped-field capture policy.
- `src/et2otlp/sinks/base.py` — `Sink` protocol (`produce_all(pairs)` + `close()`).
- `src/et2otlp/sinks/kafka.py` — Kafka `Sink` implementation plus `KafkaSinkConfig`
  and `KafkaSecurity` and the signal→topic mapping. Add a new destination by
  dropping in another `sinks/*.py` implementing `Sink`; no core changes.
- `src/et2otlp/config.py` — backend-neutral core `Config` (stream, audit_table,
  poll_interval, drift). Sink-specific settings live with the sink (`KafkaSinkConfig`).
- `src/et2otlp/entrypoints/local_runner.py` — venv/container poll loop (key-pair auth).
- `src/et2otlp/entrypoints/sproc_handler.py` — Snowpark stored proc (EXECUTE AS
  CALLER, receives config as parameters, no os.environ).
- `sql/00_config.sql` — single source of truth for all identifiers (session vars);
  `05_common_setup.sql` (run-always) + `10_snowpark_pre-deploy.sql` / `15_snowpark_post-deploy.sql` (Snowpark mode) and
  `50`/`99` (dev generator/cleanup) reference via
  IDENTIFIER($VAR) or SET+EXECUTE IMMEDIATE. The app objects live in
  `ET2OTLP.KAFKA_EXPORT`; the source event table is a pasted fully-qualified
  `ET2OTLP_EVENT_TABLE` that may sit in a **different db/schema** (its db/schema
  are derived via SPLIT_PART for the cross-db grants in `05_common_setup.sql`).

## Non-obvious technical facts

- **python-confluent-kafka 2.2.0 is on the Snowflake Anaconda channel** (conda
  name `python-confluent-kafka`; PyPI name `confluent-kafka`). The proc uses the
  same Kafka client as the local runner. Python 3.11 pinned for this reason.
- **Runtime pins must match the Snowflake Anaconda channel exactly.** The sproc
  installs from that channel via `requirements.snowflake.txt`; `pyproject.toml`
  / `uv.lock` must resolve to the same versions locally (upper-cap to the
  channel max). `snowflake-connector-python` is a transitive runtime dep of
  snowpark and is also capped in the `dev` group (for the
  `[secure-local-storage]` extra). Verify with
  `dev/scripts/check_snowflake_channel_versions.py` (also a pre-commit hook).
  When the channel moves ahead: bump `requirements.snowflake.txt`, raise the
  matching `<=` caps in `pyproject.toml`, then `uv lock`.
- **Custom event table recommended (not the default).** A dedicated custom event
  table in the user's own database (telemetry routed via `ALTER ACCOUNT SET
  EVENT_TABLE ...`) is recommended. The default account event table
  (`SNOWFLAKE.TELEMETRY.EVENTS`) also works — a stream on it creates and stays fresh
  (gets the normal ~14-day retention-extension window) — but is **not recommended**
  on least-privilege grounds: the required table `SELECT` is grantable only via the
  `SNOWFLAKE.EVENTS_ADMIN` application role (`EVENTS_VIEWER` covers the view only),
  and `EVENTS_ADMIN` also carries `TRUNCATE`/`DELETE`. `05_common_setup.sql` isolates
  it in `ET2OTLP_EVENTS_ADMIN_AR` (created only when the source db is `SNOWFLAKE`,
  granted to `SVC_RL`, never `READ_AR`).
- **Stream offset advances only via DML in a committed transaction.** Plain SELECT
  does not advance. COMMIT advances past the ENTIRE current delta (no partial).
- **Streams are supported directly on event tables:**
  `CREATE STREAM ... ON EVENT TABLE <t> APPEND_ONLY=TRUE`. The stream may live in
  a different db/schema than the event table (consumer-owned). Creating/reading a
  stream on a table needs USAGE on the event table's db/schema + SELECT on the table:
  for a custom table these go to `READ_AR`; for the default table the SELECT comes
  from `SNOWFLAKE.EVENTS_ADMIN` via `ET2OTLP_EVENTS_ADMIN_AR`. `05_common_setup.sql`
  does NOT create the event table (assumed pre-existing); it creates the stream
  (baking the source event-table FQN into the stream COMMENT) and grants SELECT on
  the stream directly.
- **OTLP JSON trace_id/span_id are lowercase HEX** (not base64). This is a
  documented deviation from standard proto3 JSON. Snowflake's TRACE column stores
  hex already, so IDs pass through without conversion.
- **google.protobuf.json_format.ParseDict uses standard proto3 JSON (base64 for
  bytes), NOT OTLP JSON.** A 32-hex-char trace_id is coincidentally valid base64,
  so ParseDict accepts it without error but decodes to 24 garbage bytes. Do NOT
  add a hex-to-base64 shim (pointless — ParseDict is blind to OTLP hex
  semantics). Use ParseDict for structure/field-name/type validation only; use
  regex for hex-id conformance. See `tests/_otlp_spec.py`.
- **OTLP JSON int64 and \*UnixNano fields are STRINGS** (proto3 encoding rule).
  Enum fields MUST be integers (not name strings) per the OTLP spec.
- **Snowpark handler contract:** no `os.environ`, no `Session` creation, session
  as first param, fully-qualified object names only (no USE DB/SCHEMA), return the
  declared type. Config sourcing differs per runtime: `Config.from_env()` (local)
  vs `Config.from_params(...)` (proc).
- **Private-key passphrase from env:** `ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE_PWD` is
  injected at runtime from the environment into the Snowpark session (both the
  connection_name path and the discrete-params path). The passphrase is never
  stored in connections.toml. Keys should always be encrypted.

## Conventions

- **uv** for dependency management. `uv sync` / `uv run pytest`.
- **Python 3.11** (`requires-python >=3.11,<3.12`). Stored proc RUNTIME_VERSION
  3.11. Keep all shared modules 3.11-compatible.
- **confluent-kafka==2.2.0** pinned to match the Snowflake channel version.
- **Snowflake channel pin sync:** keep `requirements.snowflake.txt`,
  `pyproject.toml` caps, and `uv.lock` aligned with the channel; run
  `uv run dev/scripts/check_snowflake_channel_versions.py` (pre-commit enforces).
- **opentelemetry-proto** is a dev-only dependency for conformance tests — never
  imported at runtime.
- **Per-signal Kafka topics:** `otlp_logs`, `otlp_spans`, `otlp_metrics`.
- **SQL scripts must run in one session, in order** (session variables don't
  persist across connections). All identifiers edited in `00_config.sql` only.
- **RBAC three-tier model:** access roles (`_AR`) hold privileges, functional
  roles (`_RL`) are granted to users and inherit ARs. ARs are never granted
  directly to users. MANAGED ACCESS schemas; ownership to ADMIN_RL.
- **EXECUTE AS CALLER** for the stored procedure (least privilege).
- **Do not** use unencrypted keys (`-nocrypt`) in examples or documentation.
