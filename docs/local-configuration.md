<!--
Copyright 2026 Snowflake Inc.
SPDX-License-Identifier: Apache-2.0
-->

# Local configuration reference

Environment variables for the **local runner** (`uv run et2otlp-local`), the optional **Docker runner** profile, and the **`dev/` compose harness** (OTel collectors). Copy [`dev/.env.example`](../dev/.env.example) to `dev/.env`, fill in values, then load it:

```bash
set -a && source dev/.env && set +a
uv run et2otlp-local
```

Never commit a filled-in `dev/.env`.

Snowflake **in-account** deployment (SQL scripts, RBAC, task parameters, secrets) is configured separately in [`00_config.sql`](../sql/00_config.sql) — see [`deploy-snowflake.md`](deploy-snowflake.md). Only the local/external runtime reads the variables below.

## Who reads which variables

| Consumer                                              | Variables                                                                                                                                                                                                                                                                            |
| ----------------------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| **Local runner** (`et2otlp-local`)                    | All `ET2OTLP_*` below (core + Kafka + Snowflake connection)                                                                                                                                                                                                                          |
| **Docker runner** (`docker compose --profile runner`) | Same via `env_file: ./.env`; `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS` overridden to `kafka:29092` in [`compose.yaml`](../dev/compose.yaml)                                                                                                                                    |
| **OTel collector** (`otelcol-kafka` in compose)       | `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS_DICT`, `ET2OTLP_KAFKA_TOPIC_PREFIX` from [`dev/.env`](../dev/.env.example); `ET2OTLP_KAFKA_SASL_*` or `ET2OTLP_KAFKA_SSL_*` after you uncomment the matching block in [`otel-collector-config.kafka.yaml`](../dev/otel-collector-config.kafka.yaml) |

---

## Snowflake connection

Used by the local runner to open a Snowpark session (key-pair auth). Prefer a named connection in `~/.snowflake/connections.toml`; see [`dev/connections.toml.example`](../dev/connections.toml.example).

| Variable                                 | Required                                      | Default | Description                                                                                                                      |
| ---------------------------------------- | --------------------------------------------- | ------- | -------------------------------------------------------------------------------------------------------------------------------- |
| `ET2OTLP_SNOWFLAKE_CONNECTION_NAME`      | One of connection-name **or** discrete params | —       | Named entry in `connections.toml` (e.g. `et2otlp`). When set, discrete `ET2OTLP_SNOWFLAKE_ACCOUNT` / `_USER` / etc. are ignored. |
| `ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE_PWD` | If the key file is encrypted (recommended)    | —       | Passphrase for the RSA private key. Injected at runtime; never stored in `connections.toml`.                                     |
| `ET2OTLP_SNOWFLAKE_ACCOUNT`              | If `CONNECTION_NAME` unset                    | —       | Snowflake account identifier (`myorg-myaccount`).                                                                                |
| `ET2OTLP_SNOWFLAKE_USER`                 | If `CONNECTION_NAME` unset                    | —       | Service user (e.g. `ET2OTLP_SVC`).                                                                                               |
| `ET2OTLP_SNOWFLAKE_ROLE`                 | No                                            | —       | Role for the session (e.g. `ET2OTLP_SVC_RL`).                                                                                    |
| `ET2OTLP_SNOWFLAKE_WAREHOUSE`            | No                                            | —       | Warehouse (e.g. `ET2OTLP_WH`).                                                                                                   |
| `ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE`     | If `CONNECTION_NAME` unset                    | —       | Path to the encrypted PEM/PKCS#8 private key.                                                                                    |

---

## Source objects

Fully qualified Snowflake object names the pipeline reads and writes. Must match [`00_config.sql`](../sql/00_config.sql) (default app schema `ET2OTLP.KAFKA_EXPORT`). The source event table can live in a different db/schema and is referenced only by SQL setup, not by these runtime vars.

| Variable              | Required | Default | Description                                                                                                        |
| --------------------- | -------- | ------- | ------------------------------------------------------------------------------------------------------------------ |
| `ET2OTLP_STREAM`      | **Yes**  | —       | Append-only stream on the event table (e.g. `ET2OTLP.KAFKA_EXPORT.EVENTS_STREAM`).                                 |
| `ET2OTLP_AUDIT_TABLE` | **Yes**  | —       | Audit table used for stream-offset advancement via committed DML (e.g. `ET2OTLP.KAFKA_EXPORT.EVENTS_KAFKA_AUDIT`). |

---

## Poll loop

| Variable                        | Required | Default | Description                                                                     |
| ------------------------------- | -------- | ------- | ------------------------------------------------------------------------------- |
| `ET2OTLP_POLL_INTERVAL_SECONDS` | No       | `60`    | Seconds between `run_once` cycles. `0` = drain once and exit (cron / one-shot). |

---

## Kafka delivery

Read by `KafkaSinkConfig.from_env()` and passed to confluent-kafka as `bootstrap.servers`. Per-signal topics are `<prefix>otlp_logs`, `<prefix>otlp_spans`, `<prefix>otlp_metrics` (empty prefix matches kafkareceiver defaults).

| Variable                                 | Required         | Default    | Description                                                                                                                                                                                                                        |
| ---------------------------------------- | ---------------- | ---------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS`        | **Yes** (runner) | —          | Comma-separated broker list (`host1:9092,host2:9092`). Set to `localhost:9092` in `.env` for host `uv run`. The Docker runner profile overrides this to `kafka:29092` in compose.                                                  |
| `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS_DICT`   | otelcol only     | —          | JSON **array string** for the OTel kafkareceiver `brokers:` field (e.g. `["kafka:29092"]`). Set in [`dev/.env.example`](../dev/.env.example) for the embedded broker; ignored by the Python runner.                                |
| `ET2OTLP_KAFKA_TOPIC_PREFIX`             | No               | `""`       | Prepended to each signal topic. Must match the collector config when non-empty.                                                                                                                                                    |
| `ET2OTLP_KAFKA_SECURITY_PROTOCOL`        | No               | `SASL_SSL` | `SASL_SSL` \| `SSL` \| `SASL_PLAINTEXT` \| `PLAINTEXT`. `PLAINTEXT` is for a local/dev broker only; `dev/.env.example` sets it explicitly for the compose harness.                                                                 |
| `ET2OTLP_KAFKA_SASL_MECHANISM`           | When using SASL  | —          | `PLAIN` \| `SCRAM-SHA-256` \| `SCRAM-SHA-512` \| `OAUTHBEARER`.                                                                                                                                                                    |
| `ET2OTLP_KAFKA_SASL_USERNAME`            | When using SASL  | —          | SASL username.                                                                                                                                                                                                                     |
| `ET2OTLP_KAFKA_SASL_PASSWORD`            | When using SASL  | —          | SASL password.                                                                                                                                                                                                                     |
| `ET2OTLP_KAFKA_SSL_CA_LOCATION`          | No               | —          | Path to CA bundle (TLS / SASL_SSL).                                                                                                                                                                                                |
| `ET2OTLP_KAFKA_SSL_CERTIFICATE_LOCATION` | No               | —          | Client certificate (mTLS).                                                                                                                                                                                                         |
| `ET2OTLP_KAFKA_SSL_KEY_LOCATION`         | No               | —          | Client private key (mTLS).                                                                                                                                                                                                         |
| `ET2OTLP_KAFKA_SSL_KEY_PASSWORD`         | No               | —          | Passphrase for the client key file.                                                                                                                                                                                                |
| `ET2OTLP_KAFKA_SSL_INSECURE`             | No               | `false`    | **Local runner only.** When `true`/`1`/`yes`/`on`, disables TLS certificate verification. **Never use in production.** Snowpark: `"ssl_insecure": true` in proc `options` JSON — see [`deploy-snowflake.md`](deploy-snowflake.md). |
| `ET2OTLP_KAFKA_CLIENT_ID`                | No               | `et2otlp`  | librdkafka `client.id`.                                                                                                                                                                                                            |
| `ET2OTLP_KAFKA_DEBUG`                    | No               | —          | Comma-separated librdkafka debug contexts (e.g. `broker,security,protocol`). Snowpark: `"kafka_debug": "..."` in proc `options` JSON.                                                                                              |

Accepted truthy values for `ET2OTLP_KAFKA_SSL_INSECURE`: `1`, `true`, `yes`, `on` (case-insensitive).

**Bootstrap format:** the Python runner uses the comma-separated string (`ET2OTLP_KAFKA_BOOTSTRAP_SERVERS`). The OTel collector uses the array string (`ET2OTLP_KAFKA_BOOTSTRAP_SERVERS_DICT`). For the embedded compose broker both are set in `.env` — see below.

**Embedded compose vs external Kafka:** set `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS=localhost:9092` and `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS_DICT=["kafka:29092"]` in `.env` for the bundled broker. Host `uv run` produces to `localhost:9092`; `otelcol-kafka` consumes from `kafka:29092` via `_DICT`. The Docker runner profile overrides bootstrap to `kafka:29092` in compose. For MSK or any external cluster, set both vars to the same real broker hostnames (array form for `_DICT`).

### Embedded compose Kafka listeners

The embedded broker in [`dev/compose.yaml`](../dev/compose.yaml) advertises two client listeners:

| Listener   | Address          | Used by                                                            |
| ---------- | ---------------- | ------------------------------------------------------------------ |
| `HOST`     | `localhost:9092` | Host machine, `uv run et2otlp-local`                               |
| `INTERNAL` | `kafka:29092`    | `otelcol-kafka`, `et2otlp` container on the compose bridge network |

**Why two bootstrap variables in `.env`:** inside a container, `localhost` is the container itself, not the host. So `.env` keeps `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS=localhost:9092` for host-native runs, and sets `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS_DICT=["kafka:29092"]` for `otelcol-kafka` (the contrib image is distroless — no shell — so both values live in `.env` and are loaded via `env_file:`). The runner profile overrides `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS` to `kafka:29092` in compose so you do not have to flip `.env` when switching between host `uv run` and `--profile runner`.

**Do not:**

- Set `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS=kafka:29092` in `.env` when you also use `uv run` on the host against the embedded broker — host `uv` would fail.
- Omit `ET2OTLP_KAFKA_TOPIC_PREFIX` — the collector config references it (empty string is fine).

**Switching to external Kafka:** set real broker hostnames in both bootstrap vars, set `ET2OTLP_KAFKA_SECURITY_PROTOCOL` and creds, and uncomment the matching security block in [`otel-collector-config.kafka.yaml`](../dev/otel-collector-config.kafka.yaml) (see below).

### OTel collector Kafka config

[`dev/otel-collector-config.kafka.yaml`](../dev/otel-collector-config.kafka.yaml) is the **only** collector config for Kafka. As committed it is **PLAINTEXT** (no `tls:` / `auth:`) for the embedded compose broker.

The Python runner reads `ET2OTLP_KAFKA_*` from `.env` and switches `SASL_SSL` / `SSL` / `PLAINTEXT` without code changes. The OTel **kafkareceiver** is different: its YAML is fixed at collector startup. `${env:VAR}` works for scalar values (brokers, topics, SASL username, cert paths), but you cannot enable auth from env alone — an empty `auth.sasl` block still makes the receiver attempt SASL and fail against a PLAINTEXT broker.

**For anything other than PLAINTEXT**, edit the YAML locally (do not commit secrets):

| Mode                    | `.env`                                      | `otel-collector-config.kafka.yaml`                                                                    |
| ----------------------- | ------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| **PLAINTEXT** (default) | `ET2OTLP_KAFKA_SECURITY_PROTOCOL=PLAINTEXT` | Leave both commented sections disabled                                                                |
| **SASL_SSL**            | `SASL_SSL` + `ET2OTLP_KAFKA_SASL_*`         | Uncomment the **SASL_SSL** block (`tls` + `auth.sasl`)                                                |
| **SSL / mTLS**          | `SSL` + `ET2OTLP_KAFKA_SSL_*` paths         | Uncomment the **SSL / mTLS** block (`tls` cert paths); mount cert files on `otelcol-kafka` in compose |

Use **one** security block — SASL_SSL and mTLS are mutually exclusive in typical setups.

**Already env-driven without uncommenting:** `ET2OTLP_KAFKA_BOOTSTRAP_SERVERS_DICT` and
`ET2OTLP_KAFKA_TOPIC_PREFIX` (set in `dev/.env`; brokers/topics in config).

**mTLS volume example** (add under `otelcol-kafka` in `compose.yaml` when using SSL):

```yaml
volumes:
  - ./certs/ca.pem:/secrets/ca.pem:ro
  - ./certs/client.pem:/secrets/client.pem:ro
  - ./certs/client.key:/secrets/client.key:ro
```

**Single receiver:** one `kafka` receiver with shared brokers, `group_id`, and `initial_offset`; only per-signal `logs` / `traces` / `metrics` topics differ.

---

## Schema-drift policy

Controls how unmapped Event Table fields are handled during transform. Defaults are prod-safe when unset. Full behavior: [`transform.md` § Configuring the policy](transform.md#configuring-the-policy).

| Variable                | Default | Description                                                                 |
| ----------------------- | ------- | --------------------------------------------------------------------------- |
| `ET2OTLP_DRIFT_CAPTURE` | `true`  | Capture unmapped fields to `et2otlp.unmapped.*` attributes.                 |
| `ET2OTLP_DRIFT_WARN`    | `true`  | Log a first-seen warning per unmapped `(signal, path)`.                     |
| `ET2OTLP_DRIFT_RAW`     | `false` | Also attach the full source RECORD as `et2otlp.record.raw` (dev/test only). |
| `ET2OTLP_DRIFT_STRICT`  | `false` | Raise on any unmapped field instead of capturing (canary).                  |

Accepted truthy values: `1`, `true`, `yes`, `on` (case-insensitive).

---

## Logging and troubleshooting

### Local runner

| Variable              | Default | Description                                                         |
| --------------------- | ------- | ------------------------------------------------------------------- |
| `ET2OTLP_LOG_LEVEL`   | `INFO`  | Python log level (`DEBUG`, `INFO`, `WARNING`, …).                   |
| `ET2OTLP_KAFKA_DEBUG` | —       | librdkafka debug contexts; enables broker/TLS/SASL wire-level logs. |

Example for Kafka connection issues:

```bash
export ET2OTLP_LOG_LEVEL=DEBUG
export ET2OTLP_KAFKA_DEBUG=broker,security,protocol
uv run et2otlp-local
```

Loggers: `et2otlp.local`, `et2otlp.pipeline`, `et2otlp.kafka`. librdkafka **`error_cb`** messages always surface at **ERROR** even when `ET2OTLP_LOG_LEVEL=INFO`. With `ET2OTLP_KAFKA_DEBUG` set, librdkafka also prints wire-level trace to **stderr** (visible in a local terminal; not routed into Python logging on confluent-kafka 2.2.0).

### Snowpark stored procedure

The proc cannot read env vars. Verbose logs use Snowflake's procedure **LOG_LEVEL**:

1. **Deploy-time:** uncomment `log_level: DEBUG` on the procedure in [`snowflake.yml`](../snowflake.yml), then `snow snowpark deploy`.
2. **Ad hoc:** `ALTER PROCEDURE ET2OTLP.KAFKA_EXPORT.PUSH_STREAM_TO_KAFKA(...) SET LOG_LEVEL = DEBUG;`

Python logs from `et2otlp.sproc`, `et2otlp.pipeline`, and `et2otlp.kafka` are captured in the account **event table** when LOG_LEVEL allows. For librdkafka wire logs inside Snowflake, pass `"kafka_debug": "broker,security,protocol"` in the proc **`options`** JSON (see [`deploy-snowflake.md`](deploy-snowflake.md)).

Task failures: check `INFORMATION_SCHEMA.TASK_HISTORY` and event-table LOG rows for the proc run (`logger.exception` on failure includes the exception type).

---

## Optional (not in `.env.example`)

| Variable            | Default | Description                                                      |
| ------------------- | ------- | ---------------------------------------------------------------- |
| `ET2OTLP_LOG_LEVEL` | `INFO`  | See [Logging and troubleshooting](#logging-and-troubleshooting). |
