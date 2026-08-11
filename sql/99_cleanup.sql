-- Copyright 2026 Snowflake Inc.
-- SPDX-License-Identifier: Apache-2.0

-- =============================================================================
-- 99_cleanup.sql  --  Tear down everything created by 05 (+ 10/15 in Snowpark mode)
-- =============================================================================
-- Requires 00_config.sql to have run in THIS session (uses its variables).
-- Run the whole file in ONE session (same as setup). Every statement is
-- IF EXISTS so the script is idempotent and safe to re-run.
--
-- Drop order follows reverse dependency:
--   task -> procedure -> stream -> audit -> stage -> EAI -> network rule/secret
--   -> warehouse -> schema -> database -> user -> roles
--
--   !!  DESTRUCTIVE  !!
--   * This tears down the APP objects/schema/database only. The SOURCE EVENT
--     TABLE (ET2OTLP_EVENT_TABLE) is NEVER dropped here -- it is external /
--     pre-existing and may live in a different db/schema.
--   * The SCHEMA and DATABASE drops delete data. They are correct for a full
--     teardown of the app stack this suite created, BUT if you pointed ET2OTLP_DB
--     at a PRE-EXISTING/shared database (via 00_config.sql), comment out the
--     corresponding drops below or you will delete data you did not create.
-- =============================================================================


-- ---- 1) Schema objects (ADMIN_RL owns the schema; inherits SVC_RL) ----------
USE ROLE IDENTIFIER($ET2OTLP_ADMIN_RL);

-- Task first: suspend, then drop (SVC_RL owns it; ADMIN_RL inherits SVC_RL).
ALTER TASK IF EXISTS IDENTIFIER($ET2OTLP_TASK) SUSPEND;
DROP TASK  IF EXISTS IDENTIFIER($ET2OTLP_TASK);

-- Procedure (must match the registered signature: 7 x VARCHAR).
DROP PROCEDURE IF EXISTS IDENTIFIER($ET2OTLP_PROC)(
  VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR, VARCHAR
);

DROP STREAM IF EXISTS IDENTIFIER($ET2OTLP_STREAM);
DROP TABLE  IF EXISTS IDENTIFIER($ET2OTLP_AUDIT);
DROP STAGE  IF EXISTS IDENTIFIER($ET2OTLP_STAGE);


-- ---- 2) External Access Integration (account-level; before network rule) ----
-- The EAI references the network rule, so it must be dropped first.
USE ROLE ACCOUNTADMIN;
DROP INTEGRATION IF EXISTS IDENTIFIER($ET2OTLP_EAI);


-- ---- 3) Network rule + secret (schema objects) ------------------------------
USE ROLE IDENTIFIER($ET2OTLP_ADMIN_RL);
DROP NETWORK RULE IF EXISTS IDENTIFIER($ET2OTLP_NET_RULE);
DROP SECRET       IF EXISTS IDENTIFIER($ET2OTLP_SECRET);   -- SASL only; usually absent


-- ---- 4) Source event table: intentionally NOT dropped ----------------------
-- The event table is external / pre-existing (ET2OTLP_EVENT_TABLE, possibly a
-- different db/schema) and is never created or dropped by this cleanup.


-- ---- 5) Warehouse + schema + database (SYSADMIN owns compute + db) ----------
-- SYSADMIN inherits ADMIN_RL, so it can drop the ADMIN_RL-owned schema.
USE ROLE SYSADMIN;
DROP WAREHOUSE IF EXISTS IDENTIFIER($ET2OTLP_WH);

-- DESTRUCTIVE: dropping the schema/database removes anything else inside them.
-- Comment out if ET2OTLP_DB is a shared/pre-existing database.
DROP SCHEMA   IF EXISTS IDENTIFIER($ET2OTLP_DB_SCHEMA);
DROP DATABASE IF EXISTS IDENTIFIER($ET2OTLP_DB);


-- ---- 6) Service user + roles (USERADMIN) ------------------------------------
-- Dropping roles automatically revokes their grants (incl. account-level
-- EXECUTE [MANAGED] TASK granted to RUNTIME_AR).
USE ROLE USERADMIN;
DROP USER IF EXISTS IDENTIFIER($ET2OTLP_SVC_USER);
DROP ROLE IF EXISTS IDENTIFIER($ET2OTLP_SVC_RL);
DROP ROLE IF EXISTS IDENTIFIER($ET2OTLP_ADMIN_RL);
DROP ROLE IF EXISTS IDENTIFIER($ET2OTLP_RUNTIME_AR);
DROP ROLE IF EXISTS IDENTIFIER($ET2OTLP_WRITE_AR);
DROP ROLE IF EXISTS IDENTIFIER($ET2OTLP_READ_AR);
-- Default-event-table path only; IF EXISTS makes this a no-op for a custom table.
DROP ROLE IF EXISTS IDENTIFIER($ET2OTLP_EVENTS_ADMIN_AR);


-- ---- Verify (each SELECT should return zero rows once cleanup succeeds) ------
-- Note: SHOW ... LIKE requires a string LITERAL and rejects a session variable,
-- so we SHOW (unfiltered) and filter the result set with RESULT_SCAN, which does
-- accept $variables in the WHERE clause.
USE ROLE ACCOUNTADMIN;
USE WAREHOUSE COMPUTE_WH;  -- Change this to a generic warehouse that already exists in your account.

SHOW INTEGRATIONS;
SELECT "name" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())) WHERE "name" = $ET2OTLP_EAI;

SHOW WAREHOUSES;
SELECT "name" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())) WHERE "name" = $ET2OTLP_WH;

SHOW DATABASES;
SELECT "name" FROM TABLE(RESULT_SCAN(LAST_QUERY_ID())) WHERE "name" = $ET2OTLP_DB;
