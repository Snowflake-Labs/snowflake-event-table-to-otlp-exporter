<!--
Copyright 2026 Snowflake Inc.
SPDX-License-Identifier: Apache-2.0
-->

# Architecture

## One core, two runtimes

The core (`et2otlp.pipeline.run_once`) is runtime-agnostic. It runs unchanged in two places:

| Runtime                             | Kafka reachability                                      | Config source                                                                                 |
| ----------------------------------- | ------------------------------------------------------- | --------------------------------------------------------------------------------------------- |
| **Local runner** (venv / container) | Direct network to broker                                | `ET2OTLP_*` env / `connections.toml` — see [`local-configuration.md`](local-configuration.md) |
| **Snowpark stored proc** + Task     | Via External Access Integration (PrivateLink suggested) | SP parameters + Snowflake SECRET                                                              |

```mermaid
flowchart TD
  ET["Event Table (append-only)"] --> STR["Stream (APPEND_ONLY)"]
  STR --> GATE

  subgraph core ["et2otlp.pipeline.run_once (shared core, one transaction)"]
    direction TB
    GATE["gate: SYSTEM STREAM_HAS_DATA"] --> READ["read stream delta"]
    READ --> XFORM["router: RECORD_TYPE to OTLP JSON"]
    XFORM --> PROD["confluent-kafka produce + flush"]
    PROD --> ADV["advance offset via DML, then COMMIT"]
  end

  ADV -->|"otlp_logs / otlp_spans / otlp_metrics"| K["Kafka brokers"]
  K --> OTEL["OTel Collector kafkareceiver (otlp_json)"]

  LOCAL["Local runner: venv/container poll loop, key-pair auth"] -.calls.-> GATE
  TASK["Snowflake Task to Snowpark proc, EAI egress"] -.calls.-> GATE
```

Only the entrypoints and config sourcing differ between the two runtimes; the core (`pipeline.run_once`) is byte-identical. Offset advancement is tied to Kafka delivery inside one transaction, giving **at-least-once** delivery: if the produce/flush fails, the transaction rolls back and the same rows are retried.

```mermaid
sequenceDiagram
    participant R as run_once
    participant SF as Snowflake
    participant K as Kafka
    R->>SF: SYSTEM STREAM_HAS_DATA(stream)?
    alt stream empty
        SF-->>R: false -- skip (near-zero cost)
    else has data
        R->>SF: BEGIN
        R->>SF: SELECT * FROM stream
        SF-->>R: delta rows
        R->>R: transform rows to OTLP JSON
        R->>K: produce + flush
        alt all messages delivered
            K-->>R: ack
            R->>SF: INSERT into audit (consumes stream)
            R->>SF: COMMIT -- offset advances
        else delivery failed
            K-->>R: error
            R->>SF: ROLLBACK -- offset unchanged, retried next run
        end
    end
```

## Pluggable delivery (sinks)

The core (`pipeline.run_once`) and the transform (`otlp/`) are backend-neutral: `route()` yields generic `(signal, document)` pairs and the pipeline delivers them through a `Sink` (`sinks/base.py`). Kafka is the shipped implementation (`sinks/kafka.py`, which owns `KafkaSinkConfig` and the signal→topic mapping). A new destination is a new `sinks/*.py` implementing `Sink` — no changes to the core, config, or transform. Core `Config` holds only source/policy settings; Kafka-specific settings live in `KafkaSinkConfig`.

**Delivery scope:** the output is OTLP by *encoding* (OTLP/JSON, matching the collector's `otlp_json`), not by *transport*. The only sink shipped today is **Kafka** — this tool does **not** push to OTLP HTTP/gRPC endpoints (`/v1/traces`, `/v1/metrics`, `/v1/logs`). Delivering OTLP-encoded Kafka messages onward to an OTLP endpoint is the downstream collector's responsibility. An OTLP-HTTP sink could be added as another `sinks/*.py`, but none exists yet.

**Kafka security:** the default is **SASL_SSL** (encrypted + authenticated). Event Table telemetry can contain sensitive values (query text, object names, user IDs), so `PLAINTEXT` is for a local/dev broker only. Switch via `ET2OTLP_KAFKA_SECURITY_PROTOCOL` (local runner) or the proc's `security_protocol` parameter; `SSL` (mTLS) is also supported. The dev compose **otelcol** ships PLAINTEXT-only YAML — uncomment SASL or mTLS in [`dev/otel-collector-config.kafka.yaml`](../dev/otel-collector-config.kafka.yaml) locally to match. See [deploy-snowflake.md](deploy-snowflake.md#production-hardening) for production guidance.

## Signals → topics

Per-signal topics matching the kafkareceiver defaults (optionally prefixed):

| Event Table `RECORD_TYPE` | OTLP signal | Topic          |
| ------------------------- | ----------- | -------------- |
| `LOG`, `EVENT`            | logs        | `otlp_logs`    |
| `SPAN`, `SPAN_EVENT`      | traces      | `otlp_spans`   |
| `METRIC`                  | metrics     | `otlp_metrics` |

All record types are transformed. `SPAN_EVENT` rows are nested into their parent span's `events[]` (correlated by trace/span id within a batch); `EVENT` rows map onto the logs data model and share the `otlp_logs` topic with `LOG`.

The `router: RECORD_TYPE to OTLP JSON` step above is a declarative, schema-driven reconstruction: a shared `resource → scope → items` grouper plus per-signal `FieldSpec` maps rebuild spec-compliant OTLP/JSON from the flattened Event Table columns. It covers all five metric types (gauge, sum, histogram, exponential histogram, summary), full span status/links/dropped-counts, scope version and attributes, and log body polymorphism, and it captures any unmapped field losslessly. See [`transform.md`](transform.md) for the complete field mapping, value-encoding rules, and drift handling.

```mermaid
flowchart LR
  LOG["LOG"] --> LOGS["logs signal"]
  EVENT["EVENT"] --> LOGS
  SPAN["SPAN"] --> TRACES["traces signal"]
  SPANEVENT["SPAN_EVENT (nested into parent span)"] --> TRACES
  METRIC["METRIC"] --> METRICS["metrics signal"]
  LOGS --> TLOGS["otlp_logs"]
  TRACES --> TSPANS["otlp_spans"]
  METRICS --> TMETRICS["otlp_metrics"]
```

**Span-event nesting is per batch, not global.** A `SPAN_EVENT` is folded into its parent span's `events[]` only when both rows are drained in the *same* run (the same stream transaction / task tick). If a span's events land in a different batch than the `SPAN` row, the orphaned events are emitted as a minimal span stub (`traceId` + `spanId` + `events[]`, no name/timing) so no data is dropped — the OTel collector can re-stitch records that share a `span_id` downstream. In practice Snowflake writes a span and its events together, so a ~1-minute task tick almost always batches them; widen the task interval if you want to reduce the chance of a split.
