-- costsleuth · snowflake · 00_preflight.sql
-- Purpose : Confirm identity and read-only access, find out which usage views this role can read
--           (privileges and edition vary), and measure how fresh and how big the data is.
-- Phase   : 0 (Preflight)
-- Views   : SHOW GRANTS; ACCOUNT_USAGE.* (probes); ORGANIZATION_USAGE.USAGE_IN_CURRENCY_DAILY (optional)
-- Params  : $ROLE_NAME (the primary role returned by [A]); $LOOKBACK_DAYS (default 30)
-- Output  : see each part.
-- Notes   : [B] (SHOW GRANTS) can hang on roles with very many grants. The runner always gives it
--           its own 60 s limit, so [A]-[F] can run as one batch; with other tools, run [B] alone with
--           a short timeout. If it times out, follow the "couldn't verify" path in PLAYBOOK §Phase 0.
--           Failures in [D]-[G] are expected on some accounts: they only select fallbacks.

-- [A] Who am I? secondary_roles must be empty: {"roles":"","value":""} or similar with no roles.
--     If it lists roles or "ALL", the session may hold write privileges (PLAYBOOK §0).
SELECT CURRENT_ORGANIZATION_NAME() AS organization_name,
       CURRENT_ACCOUNT_NAME()      AS account_name,
       CURRENT_ACCOUNT()           AS account_locator,
       CURRENT_REGION()            AS region,
       CURRENT_USER()              AS user_name,
       CURRENT_ROLE()              AS primary_role,
       CURRENT_SECONDARY_ROLES()   AS secondary_roles,
       CURRENT_WAREHOUSE()         AS warehouse,
       CURRENT_VERSION()           AS snowflake_version;

-- [B] What can the primary role do? Expected (setup.md): USAGE on the costsleuth warehouse,
--     USAGE on DATABASE_ROLE SNOWFLAKE.*_VIEWER (or IMPORTED PRIVILEGES on SNOWFLAKE),
--     MONITOR USAGE on ACCOUNT. Anything that writes or administers -> not read-only.
--     Time-limit this (60 s). On roles with thousands of grants it may never return.
SHOW GRANTS TO ROLE $ROLE_NAME;

-- [C] Core usage data: reachable, how fresh, and how big? Only the last full day is counted:
--     enough to decide on large-account mode (PLAYBOOK §Large accounts) and cheap even at
--     millions of queries a day. Latency: metering up to 3-6 h, queries up to 45 min.
SELECT 'WAREHOUSE_METERING_HISTORY'                AS view_name,
       MAX(start_time)                             AS latest,
       COUNT_IF(start_time < CURRENT_DATE())       AS rows_last_full_day
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATEADD('day', -1, CURRENT_DATE())
UNION ALL
SELECT 'QUERY_HISTORY', MAX(start_time), COUNT_IF(start_time < CURRENT_DATE())
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -1, CURRENT_DATE());

-- [D] Per-query credit attribution populated? (data from mid-Aug 2024; latency up to 8 h;
--     excludes queries <= ~100 ms, idle time and Adaptive Warehouses). 0 rows -> estimate fallbacks.
SELECT COUNT(*) AS rows_last_7d, MAX(start_time) AS latest
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
WHERE start_time >= DATEADD('day', -7, CURRENT_DATE());

-- [E] ACCESS_HISTORY populated? (Enterprise Edition or higher). Error, or 0 rows while
--     QUERY_HISTORY has rows -> treat as unavailable: no read-based checks (SF8 reads, SF9, SF12).
SELECT COUNT(*) AS rows_last_1d, MAX(query_start_time) AS latest
FROM SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY
WHERE query_start_time >= DATEADD('day', -1, CURRENT_DATE());

-- [F] Which views can this role read? One cheap probe per view (LIMIT 0 reads no data).
--     Each probe succeeds or fails on its own; record the failures and use the fallbacks in
--     PLAYBOOK §Phase 0 (e.g. no TABLES -> 09 [B2], 10 [B2], 11 [A2]).
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_DAILY_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_LOAD_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_EVENTS_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_METERING_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.TABLES LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.TABLE_STORAGE_METRICS LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.STORAGE_USAGE LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.DATABASE_STORAGE_USAGE_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.DATA_TRANSFER_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.SEARCH_OPTIMIZATION_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.MATERIALIZED_VIEW_REFRESH_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.DYNAMIC_TABLE_REFRESH_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ACCELERATION_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.SERVERLESS_TASK_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.PIPE_USAGE_HISTORY LIMIT 0;
SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.SESSIONS LIMIT 0;

-- [G] Optional: actual effective price per unit, if the role can read organization billing data
--     (usually it can't; that's fine, ask the user instead). Latency up to 72 h.
SELECT usage_type,
       currency,
       SUM(usage)                                     AS units,
       SUM(usage_in_currency)                         AS amount,
       SUM(usage_in_currency) / NULLIF(SUM(usage), 0) AS effective_price_per_unit
FROM SNOWFLAKE.ORGANIZATION_USAGE.USAGE_IN_CURRENCY_DAILY
WHERE usage_date >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
  AND account_locator = CURRENT_ACCOUNT()
GROUP BY usage_type, currency
ORDER BY amount DESC;
