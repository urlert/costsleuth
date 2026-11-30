-- costsleuth · snowflake · 00_preflight.sql
-- Purpose : Confirm identity and read-only access, check which usage views are available
--           (edition/privilege dependent), and how fresh the data is.
-- Phase   : 0 (Preflight)
-- Views   : SHOW GRANTS; ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY, QUERY_HISTORY,
--           QUERY_ATTRIBUTION_HISTORY, ACCESS_HISTORY, SESSIONS;
--           ORGANIZATION_USAGE.USAGE_IN_CURRENCY_DAILY (optional)
-- Params  : $ROLE_NAME (the primary role returned by [A]); $LOOKBACK_DAYS (default 30)
-- Output  : see each part.
-- Notes   : Run [A] and [B] first. If [A] or [B] fails the read-only check (PLAYBOOK §0),
--           stop and follow safety.md §2. Parts [D]–[F] may fail; that only selects fallbacks.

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
SHOW GRANTS TO ROLE $ROLE_NAME;

-- [C] Core usage data: reachable, and how fresh? (latency: metering up to 3-6 h, queries up to 45 min)
SELECT 'WAREHOUSE_METERING_HISTORY' AS view_name,
       MIN(start_time) AS earliest, MAX(start_time) AS latest, COUNT(*) AS rows_in_window
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
UNION ALL
SELECT 'QUERY_HISTORY', MIN(start_time), MAX(start_time), COUNT(*)
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE());

-- [D] Per-query credit attribution available? (data from mid-Aug 2024; latency up to 8 h;
--     excludes queries <= ~100 ms and idle time). Error or 0 rows -> use estimate fallbacks.
SELECT COUNT(*) AS rows_last_7d, MAX(start_time) AS latest
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
WHERE start_time >= DATEADD('day', -7, CURRENT_DATE());

-- [E] ACCESS_HISTORY available? (Enterprise Edition or higher). Error, or 0 rows while
--     QUERY_HISTORY has rows -> treat as unavailable: no read-based checks (SF8 reads, SF9, SF12).
SELECT COUNT(*) AS rows_last_1d, MAX(query_start_time) AS latest
FROM SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY
WHERE query_start_time >= DATEADD('day', -1, CURRENT_DATE());

-- [F] SESSIONS available? (needs SNOWFLAKE.SECURITY_VIEWER; optional). Enables client-tool attribution.
SELECT COUNT(*) AS rows_last_1d
FROM SNOWFLAKE.ACCOUNT_USAGE.SESSIONS
WHERE created_on >= DATEADD('day', -1, CURRENT_DATE());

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
