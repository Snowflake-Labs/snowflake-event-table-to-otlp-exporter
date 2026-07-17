-- Copyright 2026 Snowflake Inc.
-- SPDX-License-Identifier: Apache-2.0

-- =============================================================================
-- 05_common_setup.sql  --  Roles/RBAC + append-only stream + audit table
-- =============================================================================
-- COMMON setup: run for BOTH operating modes (external local/container runner AND
-- the in-Snowflake Snowpark deploy). The Snowpark-only objects (network rule,
-- secret, EAI, procedure, task) live in 10_snowpark_pre-deploy.sql and 15_snowpark_post-deploy.sql.
--
-- Requires 00_config.sql to have run in THIS session (uses its variables).
--
-- Design (standard Snowflake three-tier RBAC + role separation):
--
--   ACCESS ROLES (bundle object privileges; never granted to users directly)
--     ET2OTLP_READ_AR     USAGE db/schema; SELECT on the event table + stream
--     ET2OTLP_WRITE_AR    USAGE db/schema; INSERT on the audit table
--     ET2OTLP_RUNTIME_AR  USAGE warehouse (+ procedure + EAI granted in 10;
--                          + CREATE/EXECUTE [MANAGED] TASK granted in 15)
--     ET2OTLP_EVENTS_ADMIN_AR  holds SNOWFLAKE.EVENTS_ADMIN. Created ONLY when the
--                          source is the default SNOWFLAKE.TELEMETRY.EVENTS (a
--                          custom event table uses SELECT on READ_AR instead). Not
--                          recommended: EVENTS_ADMIN also carries TRUNCATE/DELETE
--                          on the account-wide telemetry table.
--
--   FUNCTIONAL ROLES (granted to users / own objects)
--     ET2OTLP_ADMIN_RL    deployer + owner of schema/objects.
--                          inherits READ+WRITE+RUNTIME. granted to SYSADMIN.
--     ET2OTLP_SVC_RL      runtime identity: the local-runner service user AND
--                          the task owner. inherits READ+WRITE+RUNTIME.
--
--   INHERITANCE
--     READ_AR, WRITE_AR, RUNTIME_AR [, EVENTS_ADMIN_AR]  ->  SVC_RL  ->  ADMIN_RL  ->  SYSADMIN
--     (EVENTS_ADMIN_AR is wired only for the default-event-table path)
--
--   SYSTEM-ROLE SEPARATION (Snowflake recommended)
--     USERADMIN      creates roles + the service user, wires the role hierarchy
--     SYSADMIN       creates + owns the database, schema, and warehouse
--     SECURITYADMIN  grants object privileges to the access roles
--     ACCOUNTADMIN   grants the SNOWFLAKE.EVENTS_ADMIN application role (default event table only)
--
-- ORDERING: object privileges for the stream + audit table are granted DIRECTLY
-- (no FUTURE grants) because this script creates those objects first, then grants
-- on them. The event-table read grants + warehouse USAGE come BEFORE creation so
-- ADMIN_RL (which inherits READ_AR + RUNTIME_AR) can build the stream on the
-- source event table.
-- =============================================================================


-- ---- 1) Roles + service user (USERADMIN owns user/role management) ----------
USE ROLE USERADMIN;

CREATE ROLE IF NOT EXISTS IDENTIFIER($ET2OTLP_READ_AR)    COMMENT = 'et2otlp access: read event table + stream';
CREATE ROLE IF NOT EXISTS IDENTIFIER($ET2OTLP_WRITE_AR)   COMMENT = 'et2otlp access: write audit table';
CREATE ROLE IF NOT EXISTS IDENTIFIER($ET2OTLP_RUNTIME_AR) COMMENT = 'et2otlp access: warehouse + procedure + EAI usage';
CREATE ROLE IF NOT EXISTS IDENTIFIER($ET2OTLP_ADMIN_RL)   COMMENT = 'et2otlp functional: deployer + object/proc owner';
CREATE ROLE IF NOT EXISTS IDENTIFIER($ET2OTLP_SVC_RL)     COMMENT = 'et2otlp functional: runtime (local runner + task owner)';

-- TYPE = SERVICE: key-pair / OAuth only (no password, no MFA) -- correct for an
-- unattended service account.
CREATE USER IF NOT EXISTS IDENTIFIER($ET2OTLP_SVC_USER)
  TYPE         = SERVICE
  DEFAULT_ROLE = $ET2OTLP_SVC_RL
  COMMENT      = 'et2otlp service account (local runner + task)';

-- Attach a public key to the service user. Or, disable and use WIF/OAuth/etc. instead.
ALTER USER IDENTIFIER($ET2OTLP_SVC_USER) SET RSA_PUBLIC_KEY = $RSA_PUBLIC_KEY_MATERIAL;

-- ---- 2) Role hierarchy (USERADMIN owns the roles it created) ----------------
GRANT ROLE IDENTIFIER($ET2OTLP_READ_AR)    TO ROLE IDENTIFIER($ET2OTLP_SVC_RL);
GRANT ROLE IDENTIFIER($ET2OTLP_WRITE_AR)   TO ROLE IDENTIFIER($ET2OTLP_SVC_RL);
GRANT ROLE IDENTIFIER($ET2OTLP_RUNTIME_AR) TO ROLE IDENTIFIER($ET2OTLP_SVC_RL);
GRANT ROLE IDENTIFIER($ET2OTLP_SVC_RL)     TO ROLE IDENTIFIER($ET2OTLP_ADMIN_RL);

-- Surface the functional admin role under SYSADMIN for manageability.
-- (This must also be granted to any human user who should be able to
-- deploy code changes)
GRANT ROLE IDENTIFIER($ET2OTLP_ADMIN_RL)   TO ROLE SYSADMIN;
--   GRANT ROLE IDENTIFIER($ET2OTLP_ADMIN_RL) TO USER <deployer_user>;

-- Assign the runtime role to the service account user.
GRANT ROLE IDENTIFIER($ET2OTLP_SVC_RL)     TO USER IDENTIFIER($ET2OTLP_SVC_USER);


-- ---- 3) Database + schema + warehouse (SYSADMIN owns compute + data) --------
USE ROLE SYSADMIN;

CREATE DATABASE IF NOT EXISTS IDENTIFIER($ET2OTLP_DB);
CREATE SCHEMA   IF NOT EXISTS IDENTIFIER($ET2OTLP_DB_SCHEMA);

-- Hand the schema to the admin role so it owns the objects it creates below (and
-- the stage/procedure it creates in 10_snowpark_pre-deploy.sql).
GRANT OWNERSHIP ON SCHEMA IDENTIFIER($ET2OTLP_DB_SCHEMA)
  TO ROLE IDENTIFIER($ET2OTLP_ADMIN_RL) REVOKE CURRENT GRANTS;

-- MANAGED ACCESS: only the schema owner (ADMIN_RL) / roles with MANAGE GRANTS
-- can grant privileges on objects in this schema, preventing object owners from
-- making independent grants that bypass the access-role hierarchy.
ALTER SCHEMA IDENTIFIER($ET2OTLP_DB_SCHEMA) ENABLE MANAGED ACCESS;

-- Cost-controlled warehouse for the local runner (the task uses serverless
-- compute). Auto-suspend quickly and start suspended to avoid idle billing.
CREATE WAREHOUSE IF NOT EXISTS IDENTIFIER($ET2OTLP_WH)
  WAREHOUSE_SIZE      = 'XSMALL'
  AUTO_SUSPEND        = 60
  AUTO_RESUME         = TRUE
  INITIALLY_SUSPENDED = TRUE
  COMMENT             = 'et2otlp runtime warehouse';

-- DEFAULT_WAREHOUSE must be set after the warehouse exists, and ALTER USER is a
-- user-management privilege -> run it as USERADMIN (NOT SYSADMIN).
USE ROLE USERADMIN;
ALTER USER IDENTIFIER($ET2OTLP_SVC_USER) SET DEFAULT_WAREHOUSE = $ET2OTLP_WH;


-- ---- 4) Prerequisite privileges (BEFORE object creation) --------------------
-- Everything ADMIN_RL needs to build the stream on the source event table:
-- db/schema USAGE, warehouse USAGE (to run the CREATE DDL), and read access to
-- the source event table. Direct grants on the stream/audit come in section 6,
-- after they exist.
USE ROLE SECURITYADMIN;

-- USAGE on db + schema for every access role (each is independently usable).
GRANT USAGE ON DATABASE IDENTIFIER($ET2OTLP_DB)        TO ROLE IDENTIFIER($ET2OTLP_READ_AR);
GRANT USAGE ON DATABASE IDENTIFIER($ET2OTLP_DB)        TO ROLE IDENTIFIER($ET2OTLP_WRITE_AR);
GRANT USAGE ON DATABASE IDENTIFIER($ET2OTLP_DB)        TO ROLE IDENTIFIER($ET2OTLP_RUNTIME_AR);
GRANT USAGE ON SCHEMA   IDENTIFIER($ET2OTLP_DB_SCHEMA) TO ROLE IDENTIFIER($ET2OTLP_READ_AR);
GRANT USAGE ON SCHEMA   IDENTIFIER($ET2OTLP_DB_SCHEMA) TO ROLE IDENTIFIER($ET2OTLP_WRITE_AR);
GRANT USAGE ON SCHEMA   IDENTIFIER($ET2OTLP_DB_SCHEMA) TO ROLE IDENTIFIER($ET2OTLP_RUNTIME_AR);

-- Warehouse USAGE for RUNTIME_AR (ADMIN_RL inherits it and needs the warehouse to
-- run the CREATE STREAM / CREATE TABLE DDL below; the local runner uses it too).
GRANT USAGE ON WAREHOUSE IDENTIFIER($ET2OTLP_WH) TO ROLE IDENTIFIER($ET2OTLP_RUNTIME_AR);

-- Grant read access to the source event table. Handled differently for a custom
-- event table vs the DEFAULT event table in the shared SNOWFLAKE database:
--   * ELSE (a normal/custom event table) -> GRANT USAGE on its db + schema and
--     SELECT on the event table, all to READ_AR (which stays read-only).
--   * IF ET2OTLP_ET_DB = SNOWFLAKE (default event table, NOT recommended) -> the
--     ONLY predefined role granting the required table SELECT is
--     SNOWFLAKE.EVENTS_ADMIN, which also carries TRUNCATE/DELETE on the account-wide
--     telemetry table. It is isolated in a dedicated access role
--     ET2OTLP_EVENTS_ADMIN_AR (NOT READ_AR) and granted to SVC_RL. See the
--     default-event-table block below.

-- Custom event table (any db other than SNOWFLAKE): USAGE grants as SECURITYADMIN
-- (still the current role from section 4 above).
EXECUTE IMMEDIATE $$
DECLARE
  et_db     STRING;
  et_schema STRING;
  et_full   STRING;
  read_ar   STRING;
BEGIN
  SELECT $ET2OTLP_ET_DB, $ET2OTLP_ET_SCHEMA, $ET2OTLP_EVENT_TABLE, $ET2OTLP_READ_AR
    INTO :et_db, :et_schema, :et_full, :read_ar;
  IF (UPPER(:et_db) <> 'SNOWFLAKE') THEN
    GRANT USAGE  ON DATABASE IDENTIFIER(:et_db)     TO ROLE IDENTIFIER(:read_ar);
    GRANT USAGE  ON SCHEMA   IDENTIFIER(:et_schema) TO ROLE IDENTIFIER(:read_ar);
    GRANT SELECT ON TABLE    IDENTIFIER(:et_full)   TO ROLE IDENTIFIER(:read_ar);
  END IF;
END;
$$;

-- Default Snowflake event table (NOT RECOMMENDED): grant the SNOWFLAKE.EVENTS_ADMIN
-- application role -- the only predefined role that grants SELECT on the default
-- event table (EVENTS_VIEWER grants SELECT on the EVENTS_VIEW view only, which is
-- NOT sufficient to create or read a stream on the table). EVENTS_ADMIN also carries
-- TRUNCATE/DELETE, so it is isolated in its own access role ET2OTLP_EVENTS_ADMIN_AR
-- (never READ_AR) and granted to SVC_RL: the runtime reads the stream, and ADMIN_RL
-- (inheriting SVC_RL) creates it in section 5. Both blocks are skipped for a custom
-- event table.

-- Role create + hierarchy wiring (USERADMIN owns roles).
USE ROLE USERADMIN;
EXECUTE IMMEDIATE $$
DECLARE
  et_db     STRING;
  events_ar STRING;
  svc_rl    STRING;
BEGIN
  SELECT $ET2OTLP_ET_DB, $ET2OTLP_EVENTS_ADMIN_AR, $ET2OTLP_SVC_RL
    INTO :et_db, :events_ar, :svc_rl;
  IF (UPPER(:et_db) = 'SNOWFLAKE') THEN
    CREATE ROLE IF NOT EXISTS IDENTIFIER(:events_ar)
      COMMENT = 'et2otlp access: SNOWFLAKE.EVENTS_ADMIN for the default event table (not recommended)';
    GRANT ROLE IDENTIFIER(:events_ar) TO ROLE IDENTIFIER(:svc_rl);
  END IF;
END;
$$;

-- Application-role grant (requires ACCOUNTADMIN).
USE ROLE ACCOUNTADMIN;
EXECUTE IMMEDIATE $$
DECLARE
  et_db     STRING;
  events_ar STRING;
BEGIN
  SELECT $ET2OTLP_ET_DB, $ET2OTLP_EVENTS_ADMIN_AR INTO :et_db, :events_ar;
  IF (UPPER(:et_db) = 'SNOWFLAKE') THEN
    GRANT APPLICATION ROLE SNOWFLAKE.EVENTS_ADMIN TO ROLE IDENTIFIER(:events_ar);
  END IF;
END;
$$;


-- ---- 5) Create the stream + audit table (ADMIN_RL owns the schema) ----------
USE ROLE IDENTIFIER($ET2OTLP_ADMIN_RL);
USE WAREHOUSE IDENTIFIER($ET2OTLP_WH);
USE SCHEMA IDENTIFIER($ET2OTLP_DB_SCHEMA);

-- 5a) Confirm the source event table exists (fast failure if the FQN is wrong or
--     ADMIN_RL lacks USAGE/SELECT on it -- section 4 grants those to READ_AR).
--     The event table itself is NOT created here; point ET2OTLP_EVENT_TABLE at
--     your existing table in 00_config.sql.
DESCRIBE EVENT TABLE IDENTIFIER($ET2OTLP_EVENT_TABLE);

-- 5b) Append-only stream on the event table (INSERT-only; most performant type).
--     Built via EXECUTE IMMEDIATE so the SOURCE event-table FQN can be baked into
--     the stream COMMENT (COMMENT does not accept a session-variable expression).
--     The stream lives in the APP schema but reads the event table cross-db.
SET et2otlp_stream_ddl =
  'CREATE STREAM IF NOT EXISTS ' || $ET2OTLP_STREAM ||
  ' ON EVENT TABLE ' || $ET2OTLP_EVENT_TABLE ||
  ' APPEND_ONLY = TRUE' ||
  ' COMMENT = ''et2otlp: CDC source for Snowflake -> Kafka OTLP JSON; source event table: '
    || $ET2OTLP_EVENT_TABLE || '''';
EXECUTE IMMEDIATE $et2otlp_stream_ddl;

-- 5c) Audit / offset-advance table. The pipeline INSERTs one row per drained
--     batch here inside the produce transaction; that DML advances the stream
--     offset on COMMIT and doubles as a per-batch audit trail.
CREATE TABLE IF NOT EXISTS IDENTIFIER($ET2OTLP_AUDIT) (
  BATCH_TS      TIMESTAMP_NTZ NOT NULL,
  RECORD_COUNT  NUMBER        NOT NULL
)
COMMENT = 'et2otlp: one row per drained stream batch (advances stream offset).';


-- ---- 6) Direct grants on the now-created objects (SECURITYADMIN) ------------
-- No FUTURE/ALL grants: the stream + audit table exist now, so grant on them
-- directly. READ_AR gets SELECT on the STREAM only (the pipeline never reads the
-- audit table); WRITE_AR gets INSERT on the audit table.
USE ROLE SECURITYADMIN;
GRANT SELECT ON STREAM IDENTIFIER($ET2OTLP_STREAM) TO ROLE IDENTIFIER($ET2OTLP_READ_AR);
GRANT INSERT ON TABLE  IDENTIFIER($ET2OTLP_AUDIT)  TO ROLE IDENTIFIER($ET2OTLP_WRITE_AR);


-- ---- Verify -----------------------------------------------------------------
USE ROLE SECURITYADMIN;
SHOW GRANTS TO ROLE IDENTIFIER($ET2OTLP_SVC_RL);
SHOW GRANTS TO USER IDENTIFIER($ET2OTLP_SVC_USER);

USE ROLE IDENTIFIER($ET2OTLP_ADMIN_RL);
SHOW STREAMS LIKE 'EVENTS_STREAM' IN SCHEMA IDENTIFIER($ET2OTLP_DB_SCHEMA);
SELECT SYSTEM$STREAM_HAS_DATA($ET2OTLP_STREAM) AS has_data;

-- -----------------------------------------------------------------------------
-- RECORD TYPES: the stream captures ALL event-table inserts. The producer
-- transforms every record type -- LOG + EVENT -> otlp_logs, SPAN + SPAN_EVENT
-- -> otlp_spans, METRIC -> otlp_metrics. Any unrecognised record type is drained
-- and reported under skipped_by_type in the run summary (never blocks the batch).
--
-- Snowpark deploy mode ONLY: continue with 10_snowpark_pre-deploy.sql (network rule,
-- secret, EAI, stage) then deploy the procedure, then 15_snowpark_post-deploy.sql
-- (procedure grant, task). The external local/container runner needs none
-- of that -- 00_config.sql + this file are sufficient for that mode.
-- =============================================================================
