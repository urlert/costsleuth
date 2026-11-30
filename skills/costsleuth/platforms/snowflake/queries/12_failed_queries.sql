-- costsleuth · snowflake · 12_failed_queries.sql
-- Purpose : Compute burned by queries that failed, timed out or were cancelled, and the recurring
--           failures behind it. On busy accounts this is often one of the biggest findings.
-- Phase   : 3 (Workloads). Patterns: SF16
-- Views   : ACCOUNT_USAGE.QUERY_HISTORY (45 min), QUERY_ATTRIBUTION_HISTORY (8 h) for [C]
-- Params  : $QH_DAYS (default = LOOKBACK_DAYS; smaller on large accounts); $QH_FILTER (default TRUE)
-- Output  : [A] <= 30 rows (warehouse x failure class) · [B] <= 30 failing fingerprints
--           · [C] <= 30 rows (attributed credits)
-- Notes   : The failure class comes from the error message. Snowflake identifies cancellations by
--           error_message ('SQL execution canceled'), not execution_status. Timeouts say they
--           "reached its statement or warehouse timeout". Error codes differ by path (000604
--           canceled; 000630/000627 timeouts), so they're shown but not relied on.
--           est_credits = execution time x credits/hour (Gen1 rates; see 06 Notes).
--           Error messages are redacted like query text: they can contain literal values.

-- [A] Failed work by warehouse and failure class.
WITH f AS (
    SELECT warehouse_name, error_code, execution_time,
           CASE
               WHEN error_message ILIKE '%timeout%'                                   THEN 'timeout'
               WHEN error_message ILIKE '%canceled%' OR error_message ILIKE '%cancelled%' THEN 'canceled'
               WHEN UPPER(execution_status) = 'INCIDENT'                              THEN 'incident'
               ELSE 'error'
           END AS failure_class,
           execution_time / 3.6e6 *
           CASE REPLACE(UPPER(warehouse_size), '-', '')
               WHEN 'XSMALL' THEN 1 WHEN 'SMALL' THEN 2 WHEN 'MEDIUM' THEN 4 WHEN 'LARGE' THEN 8
               WHEN 'XLARGE' THEN 16 WHEN '2XLARGE' THEN 32 WHEN 'XXLARGE' THEN 32
               WHEN '3XLARGE' THEN 64 WHEN 'XXXLARGE' THEN 64 WHEN '4XLARGE' THEN 128
               WHEN '5XLARGE' THEN 256 WHEN '6XLARGE' THEN 512
           END AS est_credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
      AND (UPPER(execution_status) <> 'SUCCESS' OR error_message IS NOT NULL)
      AND ($QH_FILTER)
)
SELECT warehouse_name,
       failure_class,
       COUNT(*)                        AS failed_queries,
       ANY_VALUE(error_code)           AS sample_error_code,
       SUM(execution_time) / 3.6e6     AS exec_hours,
       SUM(est_credits)                AS est_credits,
       MAX(execution_time) / 1000      AS max_exec_s
FROM f
GROUP BY warehouse_name, failure_class
ORDER BY est_credits DESC NULLS LAST
LIMIT 30;

-- [B] Recurring failures: fingerprints that fail again and again, with their failure rate.
--     A fingerprint that times out daily after running for an hour is pure waste ("fail fast").
WITH f AS (
    SELECT query_parameterized_hash, user_name, warehouse_name, query_id, start_time, execution_time,
           error_code, error_message,
           CASE
               WHEN error_message ILIKE '%timeout%'                                   THEN 'timeout'
               WHEN error_message ILIKE '%canceled%' OR error_message ILIKE '%cancelled%' THEN 'canceled'
               WHEN UPPER(execution_status) = 'INCIDENT'                              THEN 'incident'
               ELSE 'error'
           END AS failure_class,
           execution_time / 3.6e6 *
           CASE REPLACE(UPPER(warehouse_size), '-', '')
               WHEN 'XSMALL' THEN 1 WHEN 'SMALL' THEN 2 WHEN 'MEDIUM' THEN 4 WHEN 'LARGE' THEN 8
               WHEN 'XLARGE' THEN 16 WHEN '2XLARGE' THEN 32 WHEN 'XXLARGE' THEN 32
               WHEN '3XLARGE' THEN 64 WHEN 'XXXLARGE' THEN 64 WHEN '4XLARGE' THEN 128
               WHEN '5XLARGE' THEN 256 WHEN '6XLARGE' THEN 512
           END AS est_credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
      AND (UPPER(execution_status) <> 'SUCCESS' OR error_message IS NOT NULL)
      AND ($QH_FILTER)
), ranked AS (
    SELECT query_parameterized_hash,
           user_name,
           ANY_VALUE(warehouse_name)                                  AS sample_warehouse,
           COUNT(*)                                                   AS failures,
           ARRAY_AGG(DISTINCT failure_class)                          AS failure_classes,
           ANY_VALUE(error_code)                                      AS sample_error_code,
           LEFT(REGEXP_REPLACE(ANY_VALUE(error_message), $$'[^']*'$$, $$'?'$$), 200) AS sample_error_redacted,
           AVG(execution_time) / 1000                                 AS avg_exec_s_before_failing,
           SUM(est_credits)                                           AS est_credits,
           COUNT(DISTINCT TO_DATE(start_time))                        AS active_days,
           MAX(start_time)                                            AS last_start,
           MAX_BY(query_id, start_time)                               AS last_query_id
    FROM f
    GROUP BY query_parameterized_hash, user_name
    ORDER BY est_credits DESC NULLS LAST
    LIMIT 30
), all_runs AS (
    SELECT query_parameterized_hash, user_name, COUNT(*) AS runs
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND query_parameterized_hash IN (SELECT query_parameterized_hash FROM ranked)
    GROUP BY query_parameterized_hash, user_name
)
SELECT r.query_parameterized_hash, r.user_name, r.sample_warehouse, r.failures, a.runs AS all_runs,
       r.failures / NULLIF(a.runs, 0) AS failure_rate, r.failure_classes, r.sample_error_code,
       r.sample_error_redacted, r.avg_exec_s_before_failing, r.est_credits, r.active_days,
       r.last_start, r.last_query_id
FROM ranked r
LEFT JOIN all_runs a
       ON a.query_parameterized_hash = r.query_parameterized_hash
      AND a.user_name = r.user_name
ORDER BY r.est_credits DESC NULLS LAST;

-- [C] Attributed credits of failed work by warehouse and class (needs QUERY_ATTRIBUTION_HISTORY).
WITH f AS (
    SELECT query_id, warehouse_name,
           CASE
               WHEN error_message ILIKE '%timeout%'                                   THEN 'timeout'
               WHEN error_message ILIKE '%canceled%' OR error_message ILIKE '%cancelled%' THEN 'canceled'
               WHEN UPPER(execution_status) = 'INCIDENT'                              THEN 'incident'
               ELSE 'error'
           END AS failure_class
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
      AND (UPPER(execution_status) <> 'SUCCESS' OR error_message IS NOT NULL)
      AND ($QH_FILTER)
)
SELECT f.warehouse_name,
       f.failure_class,
       COUNT(*)                            AS failed_queries,
       SUM(a.credits_attributed_compute)   AS attributed_credits
FROM f
JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY a
  ON a.query_id = f.query_id
 AND a.start_time >= DATEADD('day', -$QH_DAYS - 1, CURRENT_DATE())
GROUP BY f.warehouse_name, f.failure_class
ORDER BY attributed_credits DESC
LIMIT 30;
