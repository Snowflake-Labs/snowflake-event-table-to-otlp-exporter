-- Copyright 2026 Snowflake Inc.
-- SPDX-License-Identifier: Apache-2.0

-- =============================================================================
-- 00_config.sql
-- =============================================================================
--
--   Configure (almost) everything with session variables
--
--   Session variables (SET) live ONLY for the current session and do NOT
--   persist across separate connections. You MUST run 00_config.sql and then
--   the remaining files (05 for the external runner; 05, 10, and 15 for
--   Snowpark in Snowflake) in order, in the same session.
--
--   Two easy ways:
--     * Snowsight: paste files into a single worksheet and use "Run All".
--     * CLI (one session per invocation):
--         snow sql -c et2otlp \
--           -f sql/00_config.sql \
--           -f sql/05_common_setup.sql \
--           -f sql/10_snowpark_pre-deploy.sql   -- Snowpark deploy mode only
-- =============================================================================

-- ---- Application location --------------------------------------------------
-- The APP (stream + audit for all setups; plus stage, procedure, task, network
--  rule & secret for Snowpark execution mode) lives here.
SET ET2OTLP_DB     = 'ET2OTLP';             -- application database
SET ET2OTLP_SCHEMA = 'KAFKA_EXPORT';        -- application schema (app objects only)
SET ET2OTLP_WH     = 'ET2OTLP_WH';          -- warehouse (local runner + task fallback)

-- ---- Source event table (fully-qualified; may be a DIFFERENT db + schema) ---
-- Note: Using a custom (non-default) event table is HIGHLY recommended to avoid
-- granting over-privileged access (e.g. TRUNCATE) to the runtime role. See
-- ../docs/deploy-snowfake.md for more details.
SET ET2OTLP_EVENT_TABLE = 'INFRA.TELEMETRY.EVENTS';   -- <<< CHANGE to your EXISTING event table FQN

-- Derive the event table's db + schema (for the cross-db USAGE grants in 05_common_setup.sql).
SET ET2OTLP_ET_DB     = SPLIT_PART($ET2OTLP_EVENT_TABLE, '.', 1);
SET ET2OTLP_ET_SCHEMA = SPLIT_PART($ET2OTLP_EVENT_TABLE, '.', 1) || '.' || SPLIT_PART($ET2OTLP_EVENT_TABLE, '.', 2);

-- ---- App objects (fully qualified, derived from the APP db/schema) ----------
SET ET2OTLP_DB_SCHEMA   = $ET2OTLP_DB || '.' || $ET2OTLP_SCHEMA;
SET ET2OTLP_STREAM      = $ET2OTLP_DB || '.' || $ET2OTLP_SCHEMA || '.EVENTS_STREAM';
SET ET2OTLP_AUDIT       = $ET2OTLP_DB || '.' || $ET2OTLP_SCHEMA || '.EVENTS_KAFKA_AUDIT';
SET ET2OTLP_STAGE       = $ET2OTLP_DB || '.' || $ET2OTLP_SCHEMA || '.ET2OTLP_DEPLOY';
SET ET2OTLP_PROC        = $ET2OTLP_DB || '.' || $ET2OTLP_SCHEMA || '.PUSH_STREAM_TO_KAFKA';
SET ET2OTLP_TASK        = $ET2OTLP_DB || '.' || $ET2OTLP_SCHEMA || '.PUSH_TO_KAFKA_TASK';
SET ET2OTLP_NET_RULE    = $ET2OTLP_DB || '.' || $ET2OTLP_SCHEMA || '.KAFKA_EGRESS_RULE';
SET ET2OTLP_SECRET      = $ET2OTLP_DB || '.' || $ET2OTLP_SCHEMA || '.KAFKA_SASL_SECRET';   -- SASL only

-- ---- Account-level objects -------------------------------------------------
SET ET2OTLP_EAI = 'ET2OTLP_KAFKA_EAI';         -- external access integration

-- ---- Roles (RBAC; see 05_common_setup.sql) ---------------------------------
SET ET2OTLP_ADMIN_RL        = 'ET2OTLP_ADMIN_RL';        -- functional: deployer + object/proc owner
SET ET2OTLP_SVC_RL          = 'ET2OTLP_SVC_RL';          -- functional: runtime (local runner user + task owner)
SET ET2OTLP_READ_AR         = 'ET2OTLP_READ_AR';         -- access role: read event table + stream
SET ET2OTLP_WRITE_AR        = 'ET2OTLP_WRITE_AR';        -- access role: write audit table
SET ET2OTLP_RUNTIME_AR      = 'ET2OTLP_RUNTIME_AR';      -- access role: warehouse + proc + EAI usage
SET ET2OTLP_EVENTS_ADMIN_AR = 'ET2OTLP_EVENTS_ADMIN_AR'; -- access role: holds SNOWFLAKE.EVENTS_ADMIN (created ONLY when the source is the default SNOWFLAKE.TELEMETRY.EVENTS)
SET ET2OTLP_SVC_USER        = 'ET2OTLP_SVC';             -- service account user for the local runner

-- The local runner uses ET2OTLP_SVC_USER to auth to Snowflake. By default we
-- use a keypair, however you can optionally disable this and use WIF/OAuth/etc instead.
-- Generate a key pair (see config/connections.toml.example) and paste the
-- public key body (single line, no PEM header/footer) here.
SET RSA_PUBLIC_KEY_MATERIAL = '';

-- ---- Kafka (baked into the task's CALL; local runner uses env instead) -----
SET ET2OTLP_KAFKA_BOOTSTRAP = 'broker1.kafka.tld:9093,broker2.kafka.tld:9093';
SET ET2OTLP_TOPIC_PREFIX    = '';
SET ET2OTLP_SECURITY        = 'SASL_SSL';        -- PLAINTEXT | SASL_SSL | SSL (default SASL_SSL; PLAINTEXT is local-dev only)
SET ET2OTLP_SASL_MECHANISM  = 'SCRAM-SHA-512';   -- e.g. SCRAM-SHA-512 (SASL only). Use '' for PLAINTEXT.

-- WARNING! SASL credentials are deliberately NOT stored here to avoid
-- being stored in QUERY_HISTORY as plain text. Instead, you must supply
-- them inline in 10_snowpark_pre-deploy.sql.

-- Sanity echo.
SELECT $ET2OTLP_EVENT_TABLE AS event_table, $ET2OTLP_ET_DB AS et_db, $ET2OTLP_ET_SCHEMA AS et_schema,
       $ET2OTLP_STREAM AS stream, $ET2OTLP_AUDIT AS audit, $ET2OTLP_PROC AS proc,
       $ET2OTLP_ADMIN_RL AS admin_role, $ET2OTLP_SVC_RL AS svc_role;

-- -- ---- Development-only variables --------------------------------------------
-- -- Dev telemetry generator (50_dev_telemetry_gen.sql).
-- SET ET2OTLP_DEV_LOG_LEVEL       = 'INFO';     -- LOG severities captured (INFO..FATAL)
-- SET ET2OTLP_DEV_METRIC_LEVEL    = 'ALL';      -- auto CPU/memory METRIC rows during proc runs
-- SET ET2OTLP_DEV_TRACE_LEVEL     = 'ALWAYS';   -- SPAN + SPAN_EVENT capture
-- SET ET2OTLP_DEV_LOG_EVENT_LEVEL = 'INFO';     -- RECORD_TYPE=EVENT rows (task execution status)
-- SET ET2OTLP_DEV_ITERATIONS      = 3;          -- rows the generator proc emits per run
