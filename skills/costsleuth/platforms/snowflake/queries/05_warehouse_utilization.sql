-- costsleuth · snowflake · 05_warehouse_utilization.sql
-- Purpose : Is each warehouse sized right? Workload shape (exec time, bytes scanned, spill, queueing)
--           per warehouse, concurrency from load history, and multi-cluster usage for one warehouse.
-- Phase   : 2 (Compute resources). Patterns: SF2, SF3, SF10, SF14
-- Views   : ACCOUNT_USAGE.QUERY_HISTORY (latency up to 45 min), WAREHOUSE_LOAD_HISTORY (3 h,
--           5-minute intervals), WAREHOUSE_EVENTS_HISTORY (3 h)
-- Params  : $LOOKBACK_DAYS (default 30) for [B]/[D]; $QH_DAYS (query-history window) and
--           $QH_FILTER (extra predicate, default TRUE, e.g. warehouse_name IN ('A','B')) for [A];
--           $QH_DAYS and $WAREHOUSE_NAME for [C]; $WAREHOUSE_NAME for [D]
-- Output  : [A]/[B] one row per warehouse · [C] one row per cluster · [D] event counts
-- Notes   : Times in QUERY_HISTORY are milliseconds. "Small" thresholds below are heuristics
--           (PLAYBOOK §Rules of thumb), not Snowflake rules.

-- [A] Workload shape per warehouse.
SELECT warehouse_name,
       MODE(warehouse_size)                                              AS typical_size,
       COUNT(DISTINCT warehouse_size)                                    AS sizes_seen,
       COUNT(*)                                                          AS queries,
       SUM(execution_time) / 3.6e6                                     AS exec_hours,
       APPROX_PERCENTILE(execution_time, 0.5)  / 1000                    AS p50_exec_s,
       APPROX_PERCENTILE(execution_time, 0.9)  / 1000                    AS p90_exec_s,
       APPROX_PERCENTILE(execution_time, 0.99) / 1000                    AS p99_exec_s,
       COUNT_IF(execution_time < 1000) / COUNT(*)                        AS share_under_1s,
       -- share of execution time from small queries (< 10 s and < 1 GB scanned): work that a
       -- smaller warehouse would NOT slow down much (input to the SF2 low estimate)
       SUM(IFF(execution_time < 10000 AND bytes_scanned < POWER(1024, 3), execution_time, 0))
           / NULLIF(SUM(execution_time), 0)                              AS share_exec_time_small,
       APPROX_PERCENTILE(bytes_scanned, 0.5) / POWER(1024, 2)            AS p50_scanned_mb,
       APPROX_PERCENTILE(bytes_scanned, 0.9) / POWER(1024, 3)            AS p90_scanned_gb,
       COUNT_IF(bytes_spilled_to_local_storage > 0)  / COUNT(*)          AS share_local_spill,
       COUNT_IF(bytes_spilled_to_remote_storage > 0) / COUNT(*)          AS share_remote_spill,
       SUM(bytes_spilled_to_remote_storage) / POWER(1024, 3)             AS remote_spill_gb,
       COUNT_IF(queued_overload_time > 0) / COUNT(*)                     AS share_queued,
       SUM(queued_overload_time) / 3.6e6                               AS queued_overload_hours,
       SUM(queued_provisioning_time) / 3.6e6                           AS queued_provisioning_hours
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
  AND warehouse_size IS NOT NULL
  AND ($QH_FILTER)
GROUP BY warehouse_name
ORDER BY exec_hours DESC
LIMIT 50;

-- [B] Concurrency and queueing per warehouse, over 5-minute intervals when it was active.
--     Low avg_running with tiny queries -> capacity mostly unused; frequent queueing -> undersized
--     or needs multi-cluster.
SELECT warehouse_name,
       COUNT(*)                                        AS active_5min_intervals,
       AVG(avg_running)                                AS avg_running,
       APPROX_PERCENTILE(avg_running, 0.95)            AS p95_running,
       AVG(avg_queued_load)                            AS avg_queued_load,
       COUNT_IF(avg_queued_load > 0) / COUNT(*)        AS share_intervals_queued,
       AVG(avg_queued_provisioning)                    AS avg_queued_provisioning
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_LOAD_HISTORY
WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
  AND (avg_running > 0 OR avg_queued_load > 0)
GROUP BY warehouse_name
ORDER BY active_5min_intervals DESC
LIMIT 50;

-- [C] Multi-cluster: how much work lands on each cluster of ONE warehouse.
SELECT cluster_number,
       COUNT(*)                                         AS queries,
       SUM(execution_time) / 3.6e6                    AS exec_hours,
       COUNT(DISTINCT DATE_TRUNC('hour', start_time))   AS active_hours
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE warehouse_name = '$WAREHOUSE_NAME'
  AND start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
  AND cluster_number IS NOT NULL
GROUP BY cluster_number
ORDER BY cluster_number;

-- [D] Start/stop behavior of ONE warehouse: auto-resumes, auto-suspends, cluster spin-ups.
--     One event can produce several rows (STARTED/COMPLETED), so compare like with like.
SELECT event_name, event_reason, event_state, COUNT(*) AS events
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_EVENTS_HISTORY
WHERE warehouse_name = '$WAREHOUSE_NAME'
  AND timestamp >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
  AND timestamp <  CURRENT_DATE()
GROUP BY event_name, event_reason, event_state
ORDER BY events DESC;
