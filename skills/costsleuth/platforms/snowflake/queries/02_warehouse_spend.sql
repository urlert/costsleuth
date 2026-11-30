-- costsleuth · snowflake · 02_warehouse_spend.sql
-- Purpose : Which warehouses cost most, how much of it is idle, how many hours they run,
--           and how each changed vs. the previous window.
-- Phase   : 2 (Compute resources). Patterns: SF1, SF4, SF14 (and the "why did it jump" breakdown)
-- Views   : ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY (latency up to 3 h; attributed and
--           cloud-services columns up to 6 h); QUERY_METERING_HISTORY for [B]
-- Params  : $LOOKBACK_DAYS (default 30) for [A]; $ADAPTIVE_WAREHOUSES (quoted list of the ADAPTIVE
--           warehouses from 03 [A]) and $ADAPTIVE_DAYS (default 1) for [B]
-- Output  : one row per warehouse: credits_compute, credits_cloud_services, credits_attributed_queries,
--           idle_credits, idle_share, hours_running, uptime_share, prev_credits_compute,
--           share_of_compute, first_hour_seen, hours_missing_attribution
-- Notes   : idle_credits = compute credits not attributed to any query execution (Snowflake's own
--           definition of idle). CREDITS_ATTRIBUTED_COMPUTE_QUERIES is NULL for Adaptive Warehouses;
--           if hours_missing_attribution > 0, don't trust idle_* for that warehouse.
--           credits_cloud_services here are before the daily 10% adjustment (see 01 [A]).
--           Adaptive Warehouses have no per-query attribution, so [A] shows them as 100% idle:
--           use [B] for them instead.

-- [A] Spend, idle and uptime per warehouse, current vs. previous window.
SELECT warehouse_name,
       SUM(IFF(start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_used_compute, 0))               AS credits_compute,
       SUM(IFF(start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_used_cloud_services, 0))        AS credits_cloud_services,
       SUM(IFF(start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_attributed_compute_queries, 0)) AS credits_attributed_queries,
       credits_compute - credits_attributed_queries                                                                   AS idle_credits,
       (credits_compute - credits_attributed_queries) / NULLIF(credits_compute, 0)                                    AS idle_share,
       COUNT_IF(start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()) AND credits_used_compute > 0)           AS hours_running,
       hours_running / (24 * $LOOKBACK_DAYS)                                                                          AS uptime_share,
       SUM(IFF(start_time <  DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_used_compute, 0))               AS prev_credits_compute,
       RATIO_TO_REPORT(SUM(IFF(start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_used_compute, 0))) OVER () AS share_of_compute,
       MIN(IFF(credits_used_compute > 0, start_time, NULL))                                                           AS first_hour_seen,
       COUNT_IF(start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
                AND credits_used_compute > 0 AND credits_attributed_compute_queries IS NULL)                          AS hours_missing_attribution
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATEADD('day', -2 * $LOOKBACK_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
GROUP BY warehouse_name
ORDER BY credits_compute DESC
LIMIT 50;

-- [B] Adaptive Warehouses only (type ADAPTIVE in 03 [A]; skip this part if there are none).
--     Credits per warehouse from QUERY_METERING_HISTORY, which has one row per query per metering
--     hour (latency up to 1 h). HEAVY on large accounts: it timed out over 7 days and over 3 days
--     with one warehouse at >5M queries/day, so it defaults to the last full day
--     ($ADAPTIVE_DAYS = 1) and only the warehouses in $ADAPTIVE_WAREHOUSES. Scale by
--     30 / ADAPTIVE_DAYS. If it still times out, report Adaptive Warehouse cost from 02 [A]
--     credits_compute (correct; only the idle split is wrong) and note the per-query gap.
SELECT warehouse_name,
       COUNT(DISTINCT query_id)            AS queries,
       COUNT(DISTINCT user_name)           AS users,
       SUM(credits_used_compute)           AS credits_compute,
       SUM(credits_used_cloud_services)    AS credits_cloud_services
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_METERING_HISTORY
WHERE query_metering_hour >= DATEADD('day', -$ADAPTIVE_DAYS, CURRENT_DATE())
  AND query_metering_hour <  CURRENT_DATE()
  AND warehouse_name IN ($ADAPTIVE_WAREHOUSES)
GROUP BY warehouse_name
ORDER BY credits_compute DESC
LIMIT 50;
