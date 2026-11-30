-- costsleuth · snowflake · 13_cost_by_database.sql
-- Purpose : Who is the compute for? Cost by database (= tenant on accounts with one database per
--           customer) and by query tag. Combine with 10 [A] for storage per database.
-- Phase   : 3 (Workloads), attribution view; report section "Cost by database / tenant"
-- Views   : ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY (8 h), QUERY_HISTORY (45 min)
-- Params  : $QH_DAYS (default = LOOKBACK_DAYS; smaller on large accounts); $QH_FILTER (default TRUE)
-- Output  : [A]/[B] <= 50 databases · [C] <= 50 query tags
-- Notes   : QUERY_HISTORY.DATABASE_NAME is the session's current database when the query ran, not
--           every database it touched: label results "by session database". Idle time belongs to
--           no database. Spread it in proportion only if the user asks, and say so.

-- [A] Attributed compute credits by session database (needs QUERY_ATTRIBUTION_HISTORY).
WITH a AS (
    SELECT query_id, credits_attributed_compute
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
)
SELECT COALESCE(q.database_name, '(none)')                       AS database_name,
       COUNT(*)                                                  AS queries,
       SUM(a.credits_attributed_compute)                         AS attributed_credits,
       RATIO_TO_REPORT(SUM(a.credits_attributed_compute)) OVER () AS share,
       COUNT(DISTINCT q.user_name)                               AS users,
       COUNT(DISTINCT q.warehouse_name)                          AS warehouses
FROM a
JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q
  ON q.query_id = a.query_id
 AND q.start_time >= DATEADD('day', -$QH_DAYS - 1, CURRENT_DATE())
WHERE ($QH_FILTER)
GROUP BY 1
ORDER BY attributed_credits DESC
LIMIT 50;

-- [B] Fallback without attribution: estimated credits by session database.
SELECT COALESCE(database_name, '(none)')                          AS database_name,
       COUNT(*)                                                   AS queries,
       SUM(execution_time / 3.6e6 *
           CASE REPLACE(UPPER(warehouse_size), '-', '')
               WHEN 'XSMALL' THEN 1 WHEN 'SMALL' THEN 2 WHEN 'MEDIUM' THEN 4 WHEN 'LARGE' THEN 8
               WHEN 'XLARGE' THEN 16 WHEN '2XLARGE' THEN 32 WHEN 'XXLARGE' THEN 32
               WHEN '3XLARGE' THEN 64 WHEN 'XXXLARGE' THEN 64 WHEN '4XLARGE' THEN 128
               WHEN '5XLARGE' THEN 256 WHEN '6XLARGE' THEN 512
           END)                                                   AS est_credits,
       COUNT(DISTINCT user_name)                                  AS users,
       COUNT(DISTINCT warehouse_name)                             AS warehouses
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
  AND warehouse_size IS NOT NULL
  AND ($QH_FILTER)
GROUP BY 1
ORDER BY est_credits DESC NULLS LAST
LIMIT 50;

-- [C] Attributed credits by query tag (cheap: attribution view only). Teams, tools, tenants or
--     jobs often set tags; NULL = untagged.
SELECT query_tag,
       COUNT(*)                                                   AS queries,
       SUM(credits_attributed_compute)                            AS attributed_credits,
       RATIO_TO_REPORT(SUM(credits_attributed_compute)) OVER ()   AS share,
       COUNT(DISTINCT user_name)                                  AS users
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
GROUP BY query_tag
ORDER BY attributed_credits DESC
LIMIT 50;
