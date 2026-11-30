-- costsleuth · snowflake · 03_warehouse_config.sql
-- Purpose : Current warehouse configuration (size, generation, auto-suspend, multi-cluster,
--           scaling policy, resource monitor), and the configuration changes made in the window.
-- Phase   : 2 (Compute resources). Patterns: SF1, SF2, SF10, SF14, SF17
-- Views   : SHOW WAREHOUSES (current state; needs MONITOR USAGE to list all warehouses);
--           ACCOUNT_USAGE.WAREHOUSE_EVENTS_HISTORY (latency up to 3 h), QUERY_HISTORY
-- Params  : $LOOKBACK_DAYS (default 30) for [D]/[E]; $EXCLUDE_USERS for [E] (quoted list, default
--           ''); $QH_DAYS (statement text in [E] is looked up only that far back)
-- Output  : [A]/[B]/[C] one row per warehouse · [D] <= 50 who/what rows · [E] <= 100 change events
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

-- [D] Who changes warehouse configuration? Run this summary first: one automated tool (a
--     third-party optimizer, Terraform, a scheduler) can produce hundreds of events (SF17).
--     Auto-suspend/auto-resume show up as single rows with no user; that's normal.
SELECT user_name,
       role_name,
       event_name,
       event_reason,
       COUNT(*)                        AS events,
       COUNT(DISTINCT warehouse_name)  AS warehouses,
       MIN(timestamp)                  AS first_event,
       MAX(timestamp)                  AS last_event
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_EVENTS_HISTORY
WHERE timestamp >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
  AND event_name IN ('CREATE_WAREHOUSE', 'ALTER_WAREHOUSE', 'RESIZE_WAREHOUSE', 'DROP_WAREHOUSE',
                     'CONVERT_WAREHOUSE', 'SUSPEND_WAREHOUSE', 'RESUME_WAREHOUSE')
GROUP BY user_name, role_name, event_name, event_reason
ORDER BY events DESC
LIMIT 50;

-- [E] The individual changes that matter, with the statement that made them (explains step
--     changes in spend: resizes, auto-suspend changes, new warehouses, cluster changes).
--     Put automated users from [D] in $EXCLUDE_USERS (e.g. 'OPTIMIZER_SVC'), or leave the default.
--     ALTER/CREATE WAREHOUSE text carries no data literals, so it isn't redacted, only truncated.
--     QUERY_HISTORY is narrowed BEFORE the join (it's the slow part on large accounts): only the
--     users who made these changes, and none of the bulk query types that can't be warehouse DDL.
WITH e AS (
    SELECT timestamp, warehouse_name, event_name, event_reason, event_state, user_name, role_name, query_id
    FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_EVENTS_HISTORY
    WHERE timestamp >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND event_name IN ('CREATE_WAREHOUSE', 'ALTER_WAREHOUSE', 'RESIZE_WAREHOUSE',
                         'DROP_WAREHOUSE', 'CONVERT_WAREHOUSE')
      AND COALESCE(user_name, '') NOT IN ($EXCLUDE_USERS)
    QUALIFY ROW_NUMBER() OVER (PARTITION BY query_id, warehouse_name, event_name ORDER BY timestamp DESC) = 1
    ORDER BY timestamp DESC
    LIMIT 100
), q AS (
    SELECT query_id, query_text
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS - 1, CURRENT_DATE())
      AND user_name IN (SELECT DISTINCT user_name FROM e WHERE user_name IS NOT NULL)
      AND query_type NOT IN ('SELECT', 'INSERT', 'UPDATE', 'DELETE', 'MERGE', 'COPY', 'UNLOAD',
                             'CREATE_TABLE_AS_SELECT', 'SHOW', 'DESCRIBE', 'USE', 'ALTER_SESSION',
                             'BEGIN_TRANSACTION', 'COMMIT', 'ROLLBACK', 'CALL', 'PUT_FILES', 'GET_FILES')
      AND query_id IN (SELECT query_id FROM e)
)
SELECT e.timestamp,
       e.warehouse_name,
       e.event_name,
       e.event_reason,
       e.event_state,
       e.user_name,
       e.role_name,
       LEFT(REGEXP_REPLACE(q.query_text, $$\s+$$, ' '), 300) AS statement_text
FROM e
LEFT JOIN q ON q.query_id = e.query_id
ORDER BY e.timestamp DESC;
