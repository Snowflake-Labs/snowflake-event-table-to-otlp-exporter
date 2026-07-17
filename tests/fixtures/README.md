<!--
Copyright 2026 Snowflake Inc.
SPDX-License-Identifier: Apache-2.0
-->

# Test fixtures

Two subfolders, driving the offline snapshot test:

| Folder | Contents | Direction | Used by |
| --- | --- | --- | --- |
| `event_table/` | Raw Snowflake Event Table rows (test **inputs**) | row -> OTLP | `../test_event_table_fixtures.py` (offline) |
| `golden/` | Expected OTLP/JSON output (test **outputs**) | row -> OTLP | `../test_event_table_fixtures.py` (offline) |

`event_table/` + `golden/` are a **paired** offline snapshot set: transform the input
row, compare to the golden.

## `event_table/<name>.input.json` (inputs)

Each file is a JSON array of raw rows exactly as `SnowflakeIO.read_stream`
yields them, captured **before** `_normalize_row` runs. That means:

- VARIANT/OBJECT columns (`TRACE`, `RESOURCE_ATTRIBUTES`, `SCOPE`, `RECORD`,
  `RECORD_ATTRIBUTES`, ...) are the **JSON strings** Snowpark returns, not parsed
  dicts. The escaped `\"`/`\n` inside those strings is expected.
- `TIMESTAMP`, `START_TIMESTAMP`, `OBSERVED_TIMESTAMP` are ISO-8601 strings
  (Snowpark returns them as `datetime`; the loader converts them back).

These were pulled from a real event table with
[`../../dev/scripts/dump_event_table_fixtures.py`](../../dev/scripts/dump_event_table_fixtures.py)
and then **sanitized** (account IDs, IPs, hostnames, session/query IDs, etc.
replaced with placeholders). There is one file per `RECORD_TYPE` plus a few
variants that exercise specific transform branches (e.g.
`metric_gauge_object_value` for object-valued metrics, `trace_span_with_event`
for a SPAN with correlated SPAN_EVENTs).

The test loader converts the timestamp columns to `datetime` and runs each row
through the production `_normalize_row`, so the fixtures also regression-test
normalization.

## `golden/<name>.golden.json` (outputs)

The expected result of routing the matching input through `route()`: a single,
pretty-printed **OTLP/JSON request object** — one of `resourceLogs`,
`resourceSpans`, or `resourceMetrics` (i.e. an `Export<Signal>ServiceRequest`).

### Why a single OTLP object (and not a JSON array or NDJSON)

OTLP/JSON defines one payload as one `Export<Signal>ServiceRequest` object, and
that is exactly what the OTel Collector `kafkareceiver` (`encoding: otlp_json`)
expects per Kafka message. So the most correct on-the-wire unit is a bare OTLP
object. We considered the alternatives:

- **JSON array of documents** — valid JSON, but not an OTLP or collector concept;
  purely a test wrapper. Rejected.
- **NDJSON (one OTLP object per line)** — the collector's `fileexporter` /
  `filereceiver` convention for a *stream* of payloads. Correct for many
  payloads, but forces each object onto one long, hard-to-diff line.
- **Single OTLP object per file** — chosen. Every fixture is a single resource
  and therefore routes to exactly one document (one Kafka message), so a single
  pretty-printed object is both OTLP-canonical and readable/diffable.

The test asserts `len(result.documents) == 1` to keep this invariant honest. If a
future fixture legitimately produces multiple documents (multiple resources),
switch that case to NDJSON rather than reintroducing a JSON array. The Kafka
signal (topic bucket) is asserted in the test rather than stored in the golden,
so the golden file stays pure OTLP.

## Regenerating goldens

After an intentional transform change, regenerate and review the diff:

```
UPDATE_GOLDEN=1 uv run pytest tests/test_event_table_fixtures.py
```
