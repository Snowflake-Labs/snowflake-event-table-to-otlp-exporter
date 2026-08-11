-- Copyright 2026 Snowflake Inc.
-- SPDX-License-Identifier: Apache-2.0

-- =============================================================================
-- 15_snowpark_post-deploy.sql
-- =============================================================================
-- This file creates resources only used when deploying et2otlp inside Snowpark.
-- It can be skipped if you are only running et2otlp externally (venv/container)
-- Otherwise, it must be run after creating the Snowpark Stored Procedure.

-- =============================================================================
-- Post-Deploy Config
-- =============================================================================

USE ROLE IDENTIFIER($ET2OTLP_ADMIN_RL);
USE WAREHOUSE IDENTIFIER($ET2OTLP_WH);
USE SCHEMA IDENTIFIER($ET2OTLP_DB_SCHEMA);

-- 2b) Direct USAGE on the procedure for RUNTIME_AR (no FUTURE grant needed -- the
--     proc exists now; SVC_RL inherits RUNTIME_AR and the task calls the proc).
--     ADMIN_RL owns the schema (MANAGED ACCESS), so it can grant. IDENTIFIER()
--     does not accept an arg-type suffix, so build the DDL as text.
SET et2otlp_proc_grant_ddl =
  'GRANT USAGE ON PROCEDURE ' || $ET2OTLP_PROC ||
  '(VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR) TO ROLE ' || $ET2OTLP_RUNTIME_AR;
EXECUTE IMMEDIATE $et2otlp_proc_grant_ddl;

-- 3) Manual smoke test (drains once; requires broker reachable via the EAI).
--    Uses the Kafka settings from 00_config.sql. Run AS THE RUNTIME ROLE SVC_RL
--    (the proc is EXECUTE AS CALLER) so this actually validates the least-privilege
--    path -- SVC_RL must hold every grant the task needs (stream SELECT, audit
--    INSERT, proc/EAI USAGE, secret READ), all inherited via the access roles.
--    Running it as ACCOUNTADMIN would mask a missing runtime grant.
USE ROLE IDENTIFIER($ET2OTLP_SVC_RL);
USE WAREHOUSE IDENTIFIER($ET2OTLP_WH);
SET et2otlp_proc_call = (SELECT
  'CALL ' || $ET2OTLP_PROC || '('
  || '''' || $ET2OTLP_KAFKA_BOOTSTRAP || ''', '
  || '''' || $ET2OTLP_STREAM || ''', '
  || '''' || $ET2OTLP_AUDIT || ''', '
  || '''' || $ET2OTLP_TOPIC_PREFIX || ''', '
  || '''' || $ET2OTLP_SECURITY || ''', '
  || '''' || $ET2OTLP_SASL_MECHANISM || ''', '
  || '''' || REPLACE($ET2OTLP_OPTIONS, '''', '''''') || ''')');
EXECUTE IMMEDIATE $et2otlp_proc_call;

-- Returns e.g. {"consumed": 12, "produced_documents": 3,
--               "processed_by_type": {"LOG": 12}, "skipped_by_type": {}}
-- =============================================================================
-- Scheduled task gated by SYSTEM$STREAM_HAS_DATA
-- =============================================================================
-- Identifiers come from 00_config.sql (run it first, SAME session). Do NOT edit
-- names here. Prereq: the procedure registered above.
--
-- Fires every minute but short-circuits to near-zero cost when the stream is
-- empty (the WHEN clause). Each firing drains the whole current delta in one
-- batched transaction. Owned by the runtime role SVC_RL (least privilege).
-- =============================================================================

-- Task privileges (snowpark-only, so granted here rather than in the common
-- setup). Grant BEFORE creating the task:
--   * EXECUTE [MANAGED] TASK is account-level -> ACCOUNTADMIN grants it to the
--     access role RUNTIME_AR (SVC_RL inherits it as task owner/runner; ADMIN_RL
--     inherits it too). Privileges live on access roles, never on functional
--     roles directly.
--   * CREATE TASK is a schema privilege -> the schema owner ADMIN_RL grants it
--     via RUNTIME_AR (SVC_RL inherits it and owns/creates the task).
USE ROLE ACCOUNTADMIN;
GRANT EXECUTE TASK         ON ACCOUNT TO ROLE IDENTIFIER($ET2OTLP_RUNTIME_AR);
GRANT EXECUTE MANAGED TASK ON ACCOUNT TO ROLE IDENTIFIER($ET2OTLP_RUNTIME_AR);

USE ROLE IDENTIFIER($ET2OTLP_ADMIN_RL);
GRANT CREATE TASK ON SCHEMA IDENTIFIER($ET2OTLP_DB_SCHEMA) TO ROLE IDENTIFIER($ET2OTLP_RUNTIME_AR);

USE ROLE IDENTIFIER($ET2OTLP_SVC_RL);
USE SCHEMA IDENTIFIER($ET2OTLP_DB_SCHEMA);

-- Create the task (serverless compute via USER_TASK_MANAGED_INITIAL_WAREHOUSE_SIZE).
SET et2otlp_task_ddl = (SELECT
  'CREATE OR REPLACE TASK ' || $ET2OTLP_TASK ||
  ' SCHEDULE = ''1 MINUTE''' ||
  ' USER_TASK_MANAGED_INITIAL_WAREHOUSE_SIZE = ''XSMALL''' ||
  ' WHEN SYSTEM$STREAM_HAS_DATA(''' || $ET2OTLP_STREAM || ''')' ||
  ' AS CALL ' || $ET2OTLP_PROC || '('
    || '''' || $ET2OTLP_KAFKA_BOOTSTRAP || ''', '
    || '''' || $ET2OTLP_STREAM || ''', '
    || '''' || $ET2OTLP_AUDIT || ''', '
    || '''' || $ET2OTLP_TOPIC_PREFIX || ''', '
    || '''' || $ET2OTLP_SECURITY || ''', '
    || '''' || $ET2OTLP_SASL_MECHANISM || ''', '
    || '''' || REPLACE($ET2OTLP_OPTIONS, '''', '''''') || ''')');   -- mechanism required for the SASL_SSL default
EXECUTE IMMEDIATE $et2otlp_task_ddl;

-- Tasks are created suspended; resume to start.
ALTER TASK IDENTIFIER($ET2OTLP_TASK) RESUME;

-- Show all tasks in the schema.
SHOW TASKS IN SCHEMA IDENTIFIER($ET2OTLP_DB_SCHEMA);
