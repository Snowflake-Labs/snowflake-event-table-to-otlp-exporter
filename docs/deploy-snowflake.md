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

Your event table must already exist. A **custom event table is highly recommended**. While the default account event table (`SNOWFLAKE.TELEMETRY.EVENTS`) will work, it requires granting the execution role admin access to the event table (`SNOWFLAKE.EVENTS_ADMIN`). This means the pipeline's runtime role will have destructive privlidges (e.g. `TRUNCATE`) on the event table. A custom event table avoids this — it takes an ordinary `SELECT` grant, keeping `ET2OTLP_READ_AR` truly read-only.

To use the default table anyway, set `ET2OTLP_EVENT_TABLE = 'SNOWFLAKE.TELEMETRY.EVENTS'`; `05_common_setup.sql` then creates `ET2OTLP_EVENTS_ADMIN_AR`, grants it `SNOWFLAKE.EVENTS_ADMIN`, and wires it to `SVC_RL` (isolated from `READ_AR`).

Otherwise, create a dedicated event table (ideally in a database dedicated to account-level objects) and route telemetry to it:

```sql
CREATE EVENT TABLE IF NOT EXISTS <db>.<schema>.<table>;
ALTER ACCOUNT SET EVENT_TABLE = '<db>.<schema>.<table>';
```

Set `ET2OTLP_EVENT_TABLE` in `sql/00_config.sql` to this fully-qualified name. The setup scripts (`05_common_setup.sql`) will create the stream on it.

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

- **SASL_SSL is the default** (`ET2OTLP_SECURITY` in `00_config.sql`; the proc `security_protocol` parameter; `ET2OTLP_KAFKA_SECURITY_PROTOCOL` for the local runner). `SSL` (mTLS) is also supported. `PLAINTEXT` is unencrypted + unauthenticated — **local/dev broker only**.
- The in-Snowflake path reads SASL credentials from a Snowflake **SECRET** (`10_snowpark_pre-deploy.sql` creates it, the EAI allows it, and binds it to the proc as `kafka_cred`). See [Supplying the Kafka SASL credentials](#supplying-the-kafka-sasl-credentials) below — the password is entered **only** into the native `CREATE SECRET` (which Snowflake redacts in query history), never into a `SET`/session variable (those are logged in plain text and cannot be redacted).
- Restrict Kafka topic ACLs and enable at-rest encryption on the broker side (outside this repo's control).
- **Local dev otelcol:** the compose harness ships [`dev/otel-collector-config.kafka.yaml`](../dev/otel-collector-config.kafka.yaml) with PLAINTEXT only. For SASL*SSL or mTLS against a real broker, uncomment the matching block in that file and set `ET2OTLP_KAFKA*\*`in`dev/.env` — see [`local-configuration.md`](local-configuration.md) § OTel collector Kafka config.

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
