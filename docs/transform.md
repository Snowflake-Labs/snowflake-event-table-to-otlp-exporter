<!--
Copyright 2026 Snowflake Inc.
SPDX-License-Identifier: Apache-2.0
-->

# Transform: Event Table → OTLP JSON

This document describes how et2otlp reconstructs OTLP/JSON from Snowflake Event Table rows: the field mapping per signal, the value-encoding rules, and how unmapped/unknown data is handled.

> **Scope:** this covers producing the OTLP/JSON *payload*. Delivery is a separate concern handled by a sink; the only sink shipped today publishes to **Kafka** (`encoding: otlp_json`). This tool does not push to OTLP HTTP/gRPC endpoints. See [`architecture.md`](architecture.md) for the delivery/sink layer.

## Why reconstruction (not pass-through)

Snowflake's ingest endpoint **decodes** incoming OTLP and stores it in the Event Table's relational schema (flattened columns + a semi-structured `RECORD`). By the time we read a row, the original OTLP envelope is gone, so the transform's job is to **rebuild** a spec-compliant OTLP/JSON `Export<Signal>ServiceRequest` from those columns. That rebuild is an explicit, per-field mapping — there is no generic pass-through except for the attribute key/value bags.

## Architecture

The transform is declarative and layered:

- [`otlp/_grouping.py`](../src/et2otlp/otlp/_grouping.py) — the shared structural skeleton: groups rows into one document per `resource → scope → items`.
- [`otlp/_schema.py`](../src/et2otlp/otlp/_schema.py) — the `FieldSpec` engine (`apply_specs`) that maps source paths to OTLP dest paths, with nested-path read/write and drift detection.
- [`otlp/schemas/`](../src/et2otlp/otlp/schemas/) — plain-data field maps per signal (`metric.py`, `trace.py`, `log.py`) plus `encoders.py` (enum maps and int64/uint64 encoders).
- [`otlp/metrics.py`](../src/et2otlp/otlp/metrics.py), [`traces.py`](../src/et2otlp/otlp/traces.py), [`logs.py`](../src/et2otlp/otlp/logs.py), [`events.py`](../src/et2otlp/otlp/events.py) — thin per-signal builders over the grouper + schema.
- [`otlp/router.py`](../src/et2otlp/otlp/router.py) — buckets rows by signal and invokes the right builder.

```mermaid
flowchart TD
    rows["Event Table rows"] --> grouper["Grouper: resource -> scope -> items"]
    grouper --> glue["Per-signal glue (discriminator, span correlation)"]
    schema["Declarative FieldSpec schemas"] --> applier["apply_specs"]
    glue --> applier
    applier --> otlp["OTLP JSON document"]
```

## Common fields (all signals)

| OTLP output           | Source column                                          | Notes                                        |
| --------------------- | ------------------------------------------------------ | -------------------------------------------- |
| `resource.attributes` | `RESOURCE_ATTRIBUTES`                                  | Generic key/value passthrough                |
| `scope.name`          | `SCOPE.name`                                           | Omitted when empty                           |
| `scope.version`       | `SCOPE.version`                                        | Omitted when empty                           |
| `scope.attributes`    | `SCOPE_ATTRIBUTES`                                     | Separate column; omitted when empty          |
| `*.timeUnixNano` etc. | `TIMESTAMP` / `START_TIMESTAMP` / `OBSERVED_TIMESTAMP` | Quoted nanosecond string                     |
| `traceId` / `spanId`  | `TRACE.trace_id` / `TRACE.span_id`                     | Lowercase hex passthrough, omitted when zero |

## Metrics

One Event Table row is one datapoint. Rows are grouped by resource → scope → (metric name + type); each metric carries the OTLP container for its type.

**Metric-level (from `RECORD`):**

| OTLP output             | Source                      | Notes              |
| ----------------------- | --------------------------- | ------------------ |
| `metrics[].name`        | `RECORD.metric.name`        | Always present     |
| `metrics[].description` | `RECORD.metric.description` | Omitted when empty |
| `metrics[].unit`        | `RECORD.metric.unit`        | Omitted when empty |

**`metric_type` selects the OTLP container:**

| `metric_type`           | Container              | Extra container fields                  |
| ----------------------- | ---------------------- | --------------------------------------- |
| `gauge`                 | `gauge`                | —                                       |
| `sum`                   | `sum`                  | `aggregationTemporality`, `isMonotonic` |
| `histogram`             | `histogram`            | `aggregationTemporality`                |
| `exponential_histogram` | `exponentialHistogram` | `aggregationTemporality`                |
| `summary`               | `summary`              | —                                       |

An unrecognized `metric_type` falls back to the `gauge` container with scalar value handling (it is not dropped). `aggregation_temporality` (maps `unspecified`/`delta`/`cumulative` → `0`/`1`/`2`) and `is_monotonic` are emitted **only when present** in the RECORD — no default is fabricated for an absent field.

**Scalar value (gauge/sum), by `value_type` (the declared `value_type` is authoritative):**

| `value_type`              | Output                                                | Notes                                                                     |
| ------------------------- | ----------------------------------------------------- | ------------------------------------------------------------------------- |
| `INT`                     | `asInt` (string)                                      | int64 as a decimal string, even if the stored value is a float            |
| `DOUBLE`                  | `asDouble` (number)                                   |                                                                           |
| `BOOLEAN`                 | *(no numeric value)*                                  | OTLP `NumberDataPoint` has no bool; carried on attributes instead (below) |
| `EMPTY`                   | *(no value)*                                          | Neither `asInt` nor `asDouble` — not a fabricated `0`                     |
| *(absent / unrecognized)* | `asInt`, or `asDouble` if the stored value is a float | Python-type fallback only when `value_type` is missing                    |

A `null` `VALUE` produces no numeric value (`asInt`/`asDouble` both omitted) for any `value_type`.

**BOOLEAN metrics** have no native OTLP metric representation, so the datapoint emits no numeric value and instead carries the boolean on its attributes: `et2otlp.value_type = "BOOLEAN"` (always) and `et2otlp.value` = the bool (only when the stored value is non-null). This avoids silently misrepresenting a boolean as an integer metric.

`startTimeUnixNano` is emitted for every metric datapoint (including gauges), as `"0"` when the source timestamp is zero (observed ingest behavior).

Nested value objects (histogram / exponential_histogram / summary) come from the `VALUE` column:

- **Histogram**: `count` (string), `sum`, `min`, `max`, `bucketCounts` (string array), `explicitBounds` (number array), `flags` (int).
- **Exponential histogram**: `count`, `sum`, `scale` (int), `zeroCount` (string), `positive`/`negative` `{offset, bucketCounts}`, `min`, `max`, `zeroThreshold`, `flags`.
- **Summary**: `count`, `sum`, `quantileValues[]` (`{quantile, value}`), `flags`.

Any of these sub-fields absent from the `VALUE` object is omitted from the output (e.g. a histogram with no `sum`/`min`/`max` emits only the fields it has); the transform never fabricates defaults for a missing value sub-field.

## Traces

`SPAN` rows become spans; `SPAN_EVENT` rows are nested into the parent span's `events[]` (correlated by `trace_id`+`span_id` within the batch). Orphan span-events still produce a minimal span stub so nothing is dropped.

**Span fields (from `RECORD`):**

| OTLP output                             | Source                            | Notes                                                                           |
| --------------------------------------- | --------------------------------- | ------------------------------------------------------------------------------- |
| `name`                                  | `RECORD.name`                     |                                                                                 |
| `kind`                                  | `RECORD.kind`                     | `SPAN_KIND_*` enum → int                                                        |
| `parentSpanId`                          | `RECORD.parent_span_id`           | hex                                                                             |
| `traceState`                            | `RECORD.trace_state`              |                                                                                 |
| `status.code`                           | `RECORD.status.code`              | `STATUS_CODE_*` enum → int                                                      |
| `status.message`                        | `RECORD.status.message`           | Omitted when empty                                                              |
| `droppedAttributesCount`                | `RECORD.dropped_attributes_count` | Omitted when 0                                                                  |
| `droppedEventsCount`                    | `RECORD.dropped_events_count`     | Omitted when 0                                                                  |
| `droppedLinksCount`                     | `RECORD.dropped_links_count`      | Omitted when 0                                                                  |
| `links[]`                               | `RECORD.links`                    | Each: `traceId`, `spanId`, `traceState`, `attributes`, `droppedAttributesCount` |
| `startTimeUnixNano` / `endTimeUnixNano` | `START_TIMESTAMP` / `TIMESTAMP`   |                                                                                 |

`status` accepts both the dict shape `{code, message}` and a plain-string code. Span events map `name`, `timeUnixNano`, `attributes`, and `droppedAttributesCount`.

## Logs and events

**Both `LOG` and `EVENT` map to the logs signal / `otlp_logs` topic.**

| OTLP output                             | Source                             | Notes                                                                                                       |
| --------------------------------------- | ---------------------------------- | ----------------------------------------------------------------------------------------------------------- |
| `severityText`                          | `RECORD.severity_text`             |                                                                                                             |
| `severityNumber`                        | `RECORD.severity_number`           | Read from the record only; not derived from `severity_text`; omitted when absent                            |
| `body`                                  | `VALUE`                            | Full OTLP `AnyValue` (string, int, double, bool, bytes→base64, array, kvlist); omitted when `VALUE` is null |
| `attributes`                            | `RECORD_ATTRIBUTES`                | For `EVENT`, the event name is added as an `event.name` attribute                                           |
| `timeUnixNano` / `observedTimeUnixNano` | `TIMESTAMP` / `OBSERVED_TIMESTAMP` |                                                                                                             |

## Encoding rules (OTLP proto3 JSON)

- **int64 / uint64** (e.g. datapoint `asInt`, histogram `count`, `bucketCounts`) are **strings**.
- **int32 / uint32** (e.g. `flags`, `scale`, bucket `offset`) and **double** are **numbers**.
- **Enums** (`kind`, `code`, `severityNumber`, `aggregationTemporality`) are **integers**, never name strings.
- **`traceId`/`spanId`** are lowercase hex (an OTLP-JSON deviation from proto3), not base64.

## Drift handling

The transform expects to meet data it does not yet map (e.g. if either the OTLP spec changes, or Snowflake changes how the records are parsed). See [`otlp/drift.py`](../src/et2otlp/otlp/drift.py).

- **Field-level drift (new key in a known record type) — lossless.** Any `RECORD` key the schema does not consume is captured into an attribute `et2otlp.unmapped.<dotted.path>` on the enclosing item (the datapoint / span / log record it came from), with its type preserved, plus a metric counter and a first-seen log. Only the *unmapped* keys are added — handled fields are never duplicated.
- **Signal-level drift (a brand-new `RECORD_TYPE`) — accepted loss + loud alert.** It has no OTLP mapping and no topic, so `router.py` skips it but counts and first-seen-logs it (the offset still advances, so the loss is real but visible).

### `capture` vs `raw` (important for production payload size)

`capture` (the default) attaches only the individual unmapped fields, so it does **not** bloat records. `raw` is a separate, off-by-default debug aid that attaches the *entire* original RECORD as a single `et2otlp.record.raw` JSON string — useful in dev/test but it duplicates data on every record by essentially double.

### Configuring the policy

The policy is `DriftPolicy` in [`otlp/drift.py`](../src/et2otlp/otlp/drift.py), carried on `Config.drift` and applied by `route()` via [`pipeline.run_once`](../src/et2otlp/pipeline.py). Defaults are prod-safe: `capture=true, warn=true, raw=false, strict=false`.

The local runner reads these from the environment (`Config.from_env`); all default to the prod-safe values when unset. Full list: [`local-configuration.md` § Schema-drift policy](local-configuration.md#schema-drift-policy).

| Env var                 | Default | Effect                                                               |
| ----------------------- | ------- | -------------------------------------------------------------------- |
| `ET2OTLP_DRIFT_CAPTURE` | `true`  | Capture unmapped fields to `et2otlp.unmapped.*` (lossless)           |
| `ET2OTLP_DRIFT_WARN`    | `true`  | Count + first-seen log per unmapped `(signal, path)`                 |
| `ET2OTLP_DRIFT_RAW`     | `false` | Also attach the whole RECORD as `et2otlp.record.raw` (dev/test only) |
| `ET2OTLP_DRIFT_STRICT`  | `false` | Raise `UnknownFieldError` on any unmapped field (canary only)        |

The Snowpark stored proc uses the prod-safe default via `Config.from_params`; pass a `DriftPolicy` explicitly there if a proc-side override is ever needed.

## Completeness guardrails

- [`tests/test_proto_field_coverage.py`](../tests/test_proto_field_coverage.py) — every OTLP proto field (via `opentelemetry-proto` descriptors) must be classified as either emitted or allowlisted with a reason (e.g. `dropped-on-ingest`), in the shared [`tests/_otlp_coverage.py`](../tests/_otlp_coverage.py) map. A new proto field fails the test until it is classified.
- [`tests/test_event_table_fixtures.py`](../tests/test_event_table_fixtures.py) — golden fixtures plus OTLP-proto validation of every routed document.
- [`tests/test_schema_edge_cases.py`](../tests/test_schema_edge_cases.py) and [`tests/test_drift.py`](../tests/test_drift.py) — edge cases and drift behavior.
