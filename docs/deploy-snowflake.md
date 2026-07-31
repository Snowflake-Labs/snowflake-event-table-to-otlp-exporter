<!--
Copyright 2026 Snowflake Inc.
SPDX-License-Identifier: Apache-2.0
-->

# Snowflake deployment

This guide covers the one-time setup of all Snowflake objects (roles, database, stream, secrets, stored procedure, task) needed to run et2otlp in the Snowpark runtime.

For local development and testing see the [Quick start](../README.md#quick-start-local) section in the root README.

## SQL scripts (`sql/`)

All identifiers live in **`sql/00_config.sql`** (session variables) — it is the only file you edit. The scripts must run **in one session, in order** (session variables do not persist across connections):

| File                          | Needed             | Purpose                                                                                                                                   |
| ----------------------------- | ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------- |
| `00_config.sql`               | Always             | Session variables: DB, schema, warehouse, object + role names, Kafka settings. **Edit here only.**                                        |
| `05_common_setup.sql`         | Always             | Roles + service user + RBAC, database/schema/warehouse, the append-only stream on the (external) event table, and the audit/offset table. |
| `10_snowpark_pre-deploy.sql`  | Snowpark mode only | Egress network rule, Kafka secret, External Access Integration, deploy stage.                                                             |
| `15_snowpark_post-deploy.sql` | Snowpark mode only | Task and final grants.                                                                                                                    |

## RBAC model

The custom roles follow standard three-tier Snowflake RBAC (access roles bundle object privileges; functional roles are granted to users/own objects), with system-role separation for setup (USERADMIN for identities, SYSADMIN for compute/data, SECURITYADMIN for object grants). Arrows read "is granted to":

```mermaid
flowchart TD
  READ["ET2OTLP_READ_AR (SELECT on stream; SELECT on custom event table)"] --> SVC
  WRITE["ET2OTLP_WRITE_AR (INSERT audit table)"] --> SVC
  RUNTIME["ET2OTLP_RUNTIME_AR (USAGE warehouse, procedure, EAI; CREATE + EXECUTE TASK)"] --> SVC
  EVADMIN["ET2OTLP_EVENTS_ADMIN_AR (SNOWFLAKE.EVENTS_ADMIN)"] -. default event table only .-> SVC
  SVC["ET2OTLP_SVC_RL (functional: local runner + task owner)"] --> ADMIN
  ADMIN["ET2OTLP_ADMIN_RL (functional: deployer + object/proc owner)"] --> SYS["SYSADMIN"]
  SVC -.granted to user.-> USER["ET2OTLP_SVC (SERVICE user, key-pair)"]
```

`ADMIN_RL` inherits all access roles transitively via `SVC_RL → ADMIN_RL`. The procedure runs `EXECUTE AS CALLER` (as the task owner `SVC_RL`, least-privilege); the task is owned by `SVC_RL`. `ET2OTLP_EVENTS_ADMIN_AR` is created and wired only for the (not recommended) default-event-table path — see below.

## Prerequisites

### Pre-Existing event table

Your target event table must already exist. You may use either the default account event table (`SNOWFLAKE.TELEMETRY.EVENTS`) or a custom event table in a database you own, but there are access control implications to your choice.

You can check your current configuration by running:

```sql
USE ROLE ACCOUNTADMIN;
SHOW PARAMETERS LIKE 'EVENT_TABLE' IN ACCOUNT;
```

To use the default event table, set `ET2OTLP_EVENT_TABLE = 'SNOWFLAKE.TELEMETRY.EVENTS'`. *Please note* that using the default requires granting the et2otlp execution role **full admin privileges** on the event table. This is due to limitations on the [application roles offered by Snowflake](https://docs.snowflake.com/en/developer-guide/logging-tracing/event-table-setting-up#roles-for-access-to-the-default-event-table-and-events_view) - the `EVENTS_VIEWER` role does not have `SELECT` permissions on the event table.

A custom event table avoids this limitation. You can create a custom event table (ideally in a database dedicated to account-level objects) and route telemetry to it by running:

```sql
CREATE EVENT TABLE IF NOT EXISTS <db>.<schema>.<event_table>;
ALTER ACCOUNT SET EVENT_TABLE = '<db>.<schema>.<event_table>';
```

Then set `ET2OTLP_EVENT_TABLE` in `sql/00_config.sql` to this fully-qualified name. The deployment DDL will then create a standard `SELECT` grant for the et2otlp runtime role.

## Step 1 — Common setup (`00` + `05`)

Run these first, in one session so the `SET` variables persist. Required for **both** run modes. The **user** on the connection must have `ACCOUNTADMIN` (the script `USE ROLE`s USERADMIN / SYSADMIN / SECURITYADMIN / ACCOUNTADMIN internally):

```bash
snow sql -c et2otlp_deploy \
  -f sql/00_config.sql \
  -f sql/05_common_setup.sql
```

This creates the roles + service user, database/schema/warehouse, the append-only stream on the source event table, and the audit table. No Kafka credentials are needed here — the secret lives in the Snowpark-only script (Step 2).

**External runner only?** If you run et2otlp in a venv/container (not the in-Snowflake task), you are done — skip Step 2; the local runner reaches Kafka directly and needs none of the Snowpark objects.

(Or paste `00` + `05` into one Snowsight worksheet and Run All.) The shell examples below use the default fully-qualified names from `00_config.sql` (`ET2OTLP.KAFKA_EXPORT.*`) — adjust them if you changed `00_config.sql`.

## Step 2 — Snowpark deploy (`10` + `15`, in-Snowflake mode only)

**Who deploys — role and user.** Deploy as a **human user** assuming the deployer role **`ET2OTLP_ADMIN_RL`** (it owns the schema, stage, and objects). Do **not** deploy as the service user `ET2OTLP_SVC` — it holds only the runtime role `ET2OTLP_SVC_RL` and has no DDL rights, by design (the grant is `SVC_RL → ADMIN_RL`, so admin inherits svc, not the reverse; the runtime account stays least-privilege and cannot deploy). `05_common_setup.sql` grants `ET2OTLP_ADMIN_RL` only to `SYSADMIN`, so ACCOUNTADMIN/SYSADMIN members inherit it automatically; grant it to any other human deployer explicitly:

```sql
USE ROLE USERADMIN;
GRANT ROLE ET2OTLP_ADMIN_RL TO USER <deployer>;
```

Your deploy connection should set `role = "ET2OTLP_ADMIN_RL"` and `warehouse = "ET2OTLP_WH"` (the latter gives `CREATE PROCEDURE` compute).

> **Stage path gotcha:** the stage lives in the **database** `ET2OTLP`, so the path is `@ET2OTLP.KAFKA_EXPORT.ET2OTLP_DEPLOY`. `ET2OTLP_WH` is the **warehouse**, not a database — using `@ET2OTLP_WH.KAFKA_EXPORT...` produces `Database 'ET2OTLP_WH' does not exist or not authorized`.

The deploy has three phases: pre-deploy SQL (infrastructure), `snow snowpark deploy` (procedure), and post-deploy SQL (grants + task).

> [!NOTE]
> While ACCOUNTADMIN is required for initial deployment (creation of EAI, specific grants, etc.), future code deploys/updates should be made by someone with the `$ET2OTLP_ADMIN_RL`.
> e.g. `GRANT ROLE IDENTIFIER($ET2OTLP_ADMIN_RL) TO USER <deployer_user>;`

```bash
# 1) Pre-deploy: create network rule, secret, EAI, and deploy stage.
snow sql -c et2otlp_deploy \
  -f sql/00_config.sql -f sql/10_snowpark_pre-deploy.sql \
  -D "ET2OTLP_SASL_USERNAME=<user>" -D "ET2OTLP_SASL_PASSWORD=<pass>"

# 2) Build + deploy the stored procedure via the Snowflake CLI.
snow snowpark build  -c et2otlp_deploy
snow snowpark deploy -c et2otlp_deploy --replace

# 3) Post-deploy: grant usage on proc, smoke test, create + resume task.
snow sql -c et2otlp_deploy -f sql/00_config.sql -f sql/15_snowpark_post-deploy.sql
```

The `-D` flags supply the Kafka SASL credentials to the `CREATE SECRET` in `10_snowpark_pre-deploy.sql` (required for the `SASL_SSL` default; see [Supplying the Kafka SASL credentials](#supplying-the-kafka-sasl-credentials)). Omit them (and comment out the `CREATE SECRET`) only for a PLAINTEXT dev broker.

`snow snowpark deploy` packages `src/et2otlp`, uploads it to the entity's stage, and creates the **procedure only** with the handler, packages, and `external_access_integrations` declared in [`snowflake.yml`](../snowflake.yml). Make sure the identifiers in `snowflake.yml` (database, schema, stage, EAI) match `00_config.sql` before deploying.

Re-deploy after code changes by repeating step 2 (`build` + `deploy --replace`) and re-running step 3.

## Step 3 — Teardown

The task is created by `15_snowpark_post-deploy.sql` in Step 2 (which also runs a one-shot `CALL` smoke test that drains once; needs the broker reachable via the EAI). Tear everything down with `sql/99_cleanup.sql`.

## Production Hardening

Secure-by-default settings and the patterns to use for a real deployment.

### Kafka transport

- **SASL_SSL is the default** (`ET2OTLP_SECURITY` in `00_config.sql`; the proc `security_protocol` parameter; `ET2OTLP_KAFKA_SECURITY_PROTOCOL` for the local runner). `SSL` (mTLS) is also supported. `PLAINTEXT` is unencrypted + unauthenticated — **local/dev broker only**. The local runner supports `ET2OTLP_KAFKA_SSL_INSECURE` to skip TLS verification for dev/testing — **never enable in production**. For Snowpark, pass `"ssl_insecure": true` in the proc **`options`** JSON (see below) — no code rebuild required after the initial deploy.
- The in-Snowflake path reads SASL credentials from a Snowflake **SECRET** (`10_snowpark_pre-deploy.sql` creates it, the EAI allows it, and binds it to the proc as `kafka_cred`). See [Supplying the Kafka SASL credentials](#supplying-the-kafka-sasl-credentials) below — the password is entered **only** into the native `CREATE SECRET` (which Snowflake redacts in query history), never into a `SET`/session variable (those are logged in plain text and cannot be redacted).
- Restrict Kafka topic ACLs and enable at-rest encryption on the broker side (outside this repo's control).
- **Local dev otelcol:** the compose harness ships [`dev/otel-collector-config.kafka.yaml`](../dev/otel-collector-config.kafka.yaml) with PLAINTEXT only. For SASL*SSL or mTLS against a real broker, uncomment the matching block in that file and set `ET2OTLP_KAFKA*\*`in`dev/.env` — see [`local-configuration.md`](local-configuration.md) § OTel collector Kafka config.

### Procedure `options` (JSON)

The 7th argument to `PUSH_STREAM_TO_KAFKA` is an optional JSON object string (default `{}`). Set **`ET2OTLP_OPTIONS`** in `00_config.sql` for the task smoke-test and scheduled task, or pass inline on a manual `CALL` — **no Snowpark rebuild** needed to change it.

| Key                        | Type   | Description                                                 |
| -------------------------- | ------ | ----------------------------------------------------------- |
| `ssl_insecure`             | bool   | Skip TLS cert verification — **dev/test only, never prod**  |
| `kafka_debug`              | string | librdkafka debug contexts (e.g. `broker,security,protocol`) |
| `client_id`                | string | Override librdkafka `client.id`                             |
| `ssl_ca_location`          | string | CA bundle path (mTLS / SASL_SSL)                            |
| `ssl_certificate_location` | string | Client cert path (mTLS)                                     |
| `ssl_key_location`         | string | Client key path (mTLS)                                      |
| `ssl_key_password`         | string | Client key passphrase                                       |

Do **not** put SASL passwords in `options` — use the bound SECRET. Unknown keys are logged and ignored.

**Ad-hoc dev test (MSK via NLB):**

```sql
CALL ET2OTLP.KAFKA_EXPORT.PUSH_STREAM_TO_KAFKA(
  'nlb.example.com:9096',
  'ET2OTLP.KAFKA_EXPORT.EVENTS_STREAM',
  'ET2OTLP.KAFKA_EXPORT.EVENTS_KAFKA_AUDIT',
  '',
  'SASL_SSL',
  'SCRAM-SHA-512',
  '{"ssl_insecure": true, "kafka_debug": "broker,security,protocol"}'
);
```

**Task / persistent config** — in `00_config.sql`:

```sql
SET ET2OTLP_OPTIONS = '{"ssl_insecure": true, "kafka_debug": "broker,security,protocol"}';
```

Then re-run `15_snowpark_post-deploy.sql` to recreate the task (procedure deploy not required unless handler code changed).

### Troubleshooting (Snowpark)

When a task or smoke-test `CALL` fails and the return value is unhelpful:

1. Set **`LOG_LEVEL = DEBUG`** on the procedure — uncomment `log_level: DEBUG` in [`snowflake.yml`](../snowflake.yml) and redeploy, or `ALTER PROCEDURE ... SET LOG_LEVEL = DEBUG`.
2. Query the account **event table** for LOG rows from the proc (`et2otlp.sproc`, `et2otlp.pipeline`, `et2otlp.kafka`). Failures log `logger.exception` with the exception type; Kafka TLS/SASL/handshake errors appear via librdkafka `error_cb` at ERROR.
3. For wire-level Kafka logs, set **`"kafka_debug": "broker,security,protocol"`** in the proc `options` JSON (7th `CALL` arg or `ET2OTLP_OPTIONS` in `00_config.sql`).
4. Confirm **EAI / network rule** host:port matches `ET2OTLP_KAFKA_BOOTSTRAP` in `00_config.sql` (egress is allowed only to listed brokers).
5. Check **`INFORMATION_SCHEMA.TASK_HISTORY`** for the task error message when the scheduled path fails.

See [`local-configuration.md` § Logging and troubleshooting](local-configuration.md#logging-and-troubleshooting) for the local-runner equivalents (`ET2OTLP_LOG_LEVEL`, `ET2OTLP_KAFKA_DEBUG`).

### Supplying the Kafka SASL credentials

The SASL username/password are **not** session variables. They are supplied straight to the native `CREATE SECRET` in `10_snowpark_pre-deploy.sql`, which Snowflake redacts in `QUERY_HISTORY`.

Two supported ways:

- **Snowflake CLI (recommended)** — pass them as client-side template variables so they are substituted directly into the `CREATE SECRET` before the query is sent:

  ```bash
  snow sql -c et2otlp_deploy \
    -f sql/00_config.sql -f sql/10_snowpark_pre-deploy.sql \
    -D "ET2OTLP_SASL_USERNAME=<user>" -D "ET2OTLP_SASL_PASSWORD=<pass>"
  ```

  If either `-D` is omitted the render fails (fail-closed). Prefer sourcing the values from your shell/secret manager, e.g. `-D "ET2OTLP_SASL_PASSWORD=$KAFKA_SASL_PASSWORD"`.

- **Snowsight (manual)** — Snowsight has no `-D` templating, so edit the one statement: in `10_snowpark_pre-deploy.sql` (the `CREATE SECRET` section), replace the `<% ET2OTLP_SASL_USERNAME %>` and `<% ET2OTLP_SASL_PASSWORD %>` placeholders with your literal values, then run just that `CREATE SECRET`. Because it is a native `CREATE SECRET`, the password is still redacted in query history. Do not paste the password into any `SET`/`SELECT` — only into `CREATE SECRET`. (Do not save the edited file with the real password.)

For a **PLAINTEXT dev broker**, comment out the `CREATE SECRET` statement entirely — the EAI and grants skip the secret automatically when `ET2OTLP_SECURITY` is not a SASL protocol. Or avoid a password secret altogether by using `SSL` (mTLS) with a client certificate/key instead of `SASL_SSL`.

### Secrets management

- Never commit real credentials. Keep the key-pair passphrase (`ET2OTLP_SNOWFLAKE_PRIVATE_KEY_FILE_PWD`) and Kafka SASL creds in a real secrets manager — Kubernetes Secrets/CSI driver, HashiCorp Vault, or your cloud provider's secret manager — and inject them as environment variables (local runner) or Snowflake SECRETs (stored proc) at runtime. Rotate regularly.
- Always use an **encrypted** private key (`.p8` with a passphrase); the passphrase is injected from the environment and never stored in `connections.toml`.

### Prefer Workload Identity Federation (avoid managing secrets)

When the runner executes in an environment Snowflake supports for **Workload Identity Federation (WIF)** — AWS/Azure/GCP workload identity, or Kubernetes with an OIDC token — authenticate with WIF instead of a private key. The workload assumes a cloud/OIDC identity mapped to the Snowflake service user, so there is **no private key or passphrase to store, rotate, or leak**. Use `authenticator=WORKLOAD_IDENTITY` (with the appropriate provider config) on the connection; fall back to key-pair auth only where WIF is unavailable. This is the recommended production pattern for the container/VM deployment.

### Dependency + static analysis

- `uv run ruff check src tests` includes flake8-bandit (`S`) rules for basic SAST.
- Audit dependencies with `uvx pip-audit` (it reads `uv.lock`). Note `confluent-kafka==2.2.0` is deliberately pinned to match the version on the Snowflake Anaconda channel used by the stored proc; upgrade both together.
