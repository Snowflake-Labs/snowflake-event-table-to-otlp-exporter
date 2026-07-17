-- Copyright 2026 Snowflake Inc.
-- SPDX-License-Identifier: Apache-2.0

-- =============================================================================
-- 10_snowpark_pre-deploy.sql
-- =============================================================================
-- This file creates resources only used when deploying et2otlp inside Snowpark.
-- It can be skipped if you are only running et2otlp externally (venv/container)
-- Otherwise, it must be run before creating the Snowpark Stored Procedure.

-- 1) Create the internal stage to hold deployment code artifacts.
USE ROLE IDENTIFIER($ET2OTLP_ADMIN_RL);
USE WAREHOUSE IDENTIFIER($ET2OTLP_WH);
USE SCHEMA IDENTIFIER($ET2OTLP_DB_SCHEMA);

CREATE STAGE IF NOT EXISTS IDENTIFIER($ET2OTLP_STAGE)
  COMMENT = 'et2otlp: stored proc code artifacts';


-- =============================================================================
-- Network Secret and External Access Integration
-- =============================================================================
-- Identifiers come from 00_config.sql (run it first, SAME session). Do NOT edit
-- names here. In-Snowflake deployment path only -- the local runner reaches
-- Kafka directly and needs none of this.
--
-- Broker reachability:
--   * Publicly-resolvable broker  -> the HOST_PORT egress rule below is enough.
--   * VPC-private broker          -> you ALSO need outbound PrivateLink; until
--     that lands, run the local runner from inside the broker's network.
-- =============================================================================

-- 1) Egress network rule (schema object; admin owns the schema).
USE ROLE IDENTIFIER($ET2OTLP_ADMIN_RL);
-- Build the DDL for the network rule, including transforming
-- ET2OTLP_KAFKA_BOOTSTRAP ("a:9092,b:9092") into a quoted VALUE_LIST.
SET et2otlp_net_rule_ddl = (SELECT
  'CREATE OR REPLACE NETWORK RULE ' || $ET2OTLP_NET_RULE ||
  ' MODE = EGRESS TYPE = HOST_PORT' ||
  ' VALUE_LIST = (''' || REPLACE($ET2OTLP_KAFKA_BOOTSTRAP, ',', ''',''') || ''')' ||
  ' COMMENT = ''et2otlp: outbound to Kafka brokers''');
  SELECT $et2otlp_net_rule_ddl;
EXECUTE IMMEDIATE $et2otlp_net_rule_ddl;

-- 2) Secret holding the Kafka SASL username/password. Required for the SASL_SSL
--    default; comment out this whole statement for a PLAINTEXT dev broker.
--
--    SECURITY: the password lands ONLY in this native CREATE SECRET, which Snowflake
--    REDACTS in QUERY_HISTORY. Do NOT move it into a SET/session variable -- a SET is
--    stored in query history in PLAIN TEXT and cannot be redacted. (This is also why it
--    is a native statement and not built inside EXECUTE IMMEDIATE: the text of an
--    EXECUTE IMMEDIATE is not redacted, only the CREATE SECRET it runs is.)
--
--    Supply the credentials one of two ways -- both keep the value out of query history:
--      * Snowflake CLI -- pass them as template variables (resolved client-side):
--          snow sql -c et2otlp_deploy -f sql/00_config.sql -f sql/10_snowpark_pre-deploy.sql \
--            -D "ET2OTLP_SASL_USERNAME=<user>" -D "ET2OTLP_SASL_PASSWORD=<pass>"
--      * Snowsight (manual) -- there is NO -D templating in Snowsight, so replace the two
--        <% ... %> placeholders below with your literal username/password, then run just
--        this statement. It is still a native CREATE SECRET, so the password is redacted.
--        (Do not paste the password into any SET/SELECT -- only into CREATE SECRET.)
CREATE OR REPLACE SECRET IDENTIFIER($ET2OTLP_SECRET)
  TYPE     = PASSWORD
  USERNAME = '<% ET2OTLP_SASL_USERNAME %>'
  PASSWORD = '<% ET2OTLP_SASL_PASSWORD %>';

-- 3) External Access Integration (account-level) binding the rule.
USE ROLE ACCOUNTADMIN;
-- The ALLOWED_AUTHENTICATION_SECRETS clause is included only for a SASL protocol
-- (the secret exists only then); a PLAINTEXT dev broker omits it automatically.
SET et2otlp_eai_ddl =
  'CREATE OR REPLACE EXTERNAL ACCESS INTEGRATION ' || $ET2OTLP_EAI ||
  ' ALLOWED_NETWORK_RULES = (' || $ET2OTLP_NET_RULE || ')' ||
  CASE WHEN STARTSWITH(UPPER($ET2OTLP_SECURITY), 'SASL')
       THEN ' ALLOWED_AUTHENTICATION_SECRETS = (' || $ET2OTLP_SECRET || ')'
       ELSE '' END ||
  ' ENABLED = TRUE' ||
  ' COMMENT = ''et2otlp: egress to Kafka brokers for the Snowpark producer''';
EXECUTE IMMEDIATE $et2otlp_eai_ddl;

-- Transfer ownership from ACCOUNTADMIN to ADMIN_RL (best practice: ACCOUNTADMIN
-- should not own objects). ADMIN_RL can then ALTER/DROP the integration if needed.
GRANT OWNERSHIP ON INTEGRATION IDENTIFIER($ET2OTLP_EAI)
  TO ROLE IDENTIFIER($ET2OTLP_ADMIN_RL) REVOKE CURRENT GRANTS;

-- 4) Grants: RUNTIME_AR gets EAI usage, plus READ on the SASL secret (SASL only).
GRANT USAGE ON INTEGRATION IDENTIFIER($ET2OTLP_EAI) TO ROLE IDENTIFIER($ET2OTLP_RUNTIME_AR);
EXECUTE IMMEDIATE $$
BEGIN
  IF (STARTSWITH(UPPER($ET2OTLP_SECURITY), 'SASL')) THEN
    EXECUTE IMMEDIATE
      'GRANT READ ON SECRET ' || $ET2OTLP_SECRET || ' TO ROLE ' || $ET2OTLP_RUNTIME_AR;
  END IF;
END;
$$;

-- SHOW ... LIKE requires a string literal (not a variable), so this lists all;
-- eyeball the one named by ET2OTLP_EAI.
SHOW EXTERNAL ACCESS INTEGRATIONS;
