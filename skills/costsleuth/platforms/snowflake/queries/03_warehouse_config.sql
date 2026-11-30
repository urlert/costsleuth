-- costsleuth · snowflake · 03_warehouse_config.sql
-- Purpose : Current warehouse configuration (size, generation, auto-suspend, multi-cluster,
--           scaling policy, resource monitor), and the configuration changes made in the window.
-- Phase   : 2 (Compute resources). Patterns: SF1, SF2, SF10, SF14
-- Views   : SHOW WAREHOUSES (current state; needs MONITOR USAGE to list all warehouses);
--           ACCOUNT_USAGE.WAREHOUSE_EVENTS_HISTORY (latency up to 3 h), QUERY_HISTORY
-- Params  : $LOOKBACK_DAYS (default 30) for [D]
-- Output  : [A]/[B]/[C] one row per warehouse · [D] <= 100 config-change events
-- Notes   : SHOW output columns are lowercase and must be double-quoted. auto_suspend is in
--           seconds; NULL means the warehouse never suspends. `$1` in [A] is Snowflake's flow-
--           operator syntax, NOT a placeholder. Use [A]; if your tool rejects `->>`, use [B]
--           (needs both statements in ONE session/call); if that fails too, run [C] and read it.
--           If a column doesn't exist in your account (e.g. "generation"), drop it.

-- [A] Preferred: one statement using the flow operator.
SHOW WAREHOUSES
  ->> SELECT "name", "state", "type", "size", "generation", "resource_constraint",
             "min_cluster_count", "max_cluster_count", "scaling_policy",
             "auto_suspend", "auto_resume",
             "enable_query_acceleration", "query_acceleration_max_scale_factor",
             "resource_monitor", "owner", "comment", "created_on", "resumed_on", "updated_on"
      FROM $1
      ORDER BY "name";

-- [B] Fallback: same session, two statements.
SHOW WAREHOUSES;
SELECT "name", "state", "type", "size", "generation", "resource_constraint",
       "min_cluster_count", "max_cluster_count", "scaling_policy",
       "auto_suspend", "auto_resume",
       "enable_query_acceleration", "query_acceleration_max_scale_factor",
       "resource_monitor", "owner", "comment", "created_on", "resumed_on", "updated_on"
FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
ORDER BY "name";

-- [C] Last resort: plain SHOW; read the columns above from its output.
SHOW WAREHOUSES;

-- [D] Configuration changes in the window, with the statement that made them (explains
--     step changes in spend: resizes, auto-suspend changes, new warehouses, cluster changes).
--     ALTER/CREATE WAREHOUSE text carries no data literals, so it isn't redacted, only truncated.
SELECT e.timestamp,
       e.warehouse_name,
       e.event_name,
       e.event_reason,
       e.event_state,
       e.user_name,
       e.role_name,
       LEFT(REGEXP_REPLACE(q.query_text, $$\s+$$, ' '), 300) AS statement_text
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_EVENTS_HISTORY e
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q
       ON q.query_id = e.query_id
      AND q.start_time >= DATEADD('day', -$LOOKBACK_DAYS - 1, CURRENT_DATE())
WHERE e.timestamp >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
  AND e.event_name IN ('CREATE_WAREHOUSE', 'ALTER_WAREHOUSE', 'RESIZE_WAREHOUSE',
                       'DROP_WAREHOUSE', 'CONVERT_WAREHOUSE')
QUALIFY ROW_NUMBER() OVER (PARTITION BY e.query_id, e.warehouse_name, e.event_name ORDER BY e.timestamp DESC) = 1
ORDER BY e.timestamp DESC
LIMIT 100;
