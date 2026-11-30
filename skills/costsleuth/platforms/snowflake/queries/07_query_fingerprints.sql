-- costsleuth · snowflake · 07_query_fingerprints.sql
-- Purpose : Recurring workloads. [A]/[B] group queries that differ only in literals
--           (QUERY_PARAMETERIZED_HASH) and rank them by total cost: this is where "cheap queries
--           that run 40,000 times" show up. [C] finds identical heavy SELECTs re-executed many
--           times (result cache not helping).
-- Phase   : 3 (Workloads). Patterns: SF4, SF5, SF7
-- Views   : ACCOUNT_USAGE.QUERY_HISTORY (45 min), QUERY_ATTRIBUTION_HISTORY (8 h)
-- Params  : $LOOKBACK_DAYS (default 30)
-- Output  : [A]/[B] <= 30 fingerprints · [C] <= 25 exact-text repeats
-- Notes   : Use [A] with attribution data, [B] without (estimated credits, see 06 Notes).
--           scan_ratio = partitions scanned / total; near 1.0 on large tables = little pruning.

-- [A] Fingerprints ranked by attributed credits.
WITH attributed AS (
    SELECT query_parameterized_hash,
           SUM(credits_attributed_compute) AS attributed_credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
    GROUP BY query_parameterized_hash
), shape AS (
    SELECT query_parameterized_hash,
           COUNT(*)                                                  AS runs,
           COUNT(DISTINCT query_hash)                                AS distinct_texts,
           COUNT(DISTINCT user_name)                                 AS users,
           ANY_VALUE(user_name)                                      AS sample_user,
           COUNT(DISTINCT warehouse_name)                            AS warehouses,
           ANY_VALUE(warehouse_name)                                 AS sample_warehouse,
           ANY_VALUE(query_tag)                                      AS sample_query_tag,
           ANY_VALUE(query_type)                                     AS query_type,
           COUNT(DISTINCT TO_DATE(start_time))                       AS active_days,
           SUM(execution_time) / 3.6e6                             AS exec_hours,
           AVG(execution_time) / 1000                                AS avg_exec_s,
           SUM(bytes_scanned) / POWER(1024, 4)                       AS scanned_tb,
           SUM(partitions_scanned) / NULLIF(SUM(partitions_total), 0) AS scan_ratio,
           MAX(partitions_total)                                     AS max_partitions_total,
           COUNT_IF(bytes_spilled_to_remote_storage > 0)             AS runs_with_remote_spill,
           ANY_VALUE(query_text)                                     AS sample_text
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
    GROUP BY query_parameterized_hash
), ranked AS (
    SELECT s.*, a.attributed_credits,
           a.attributed_credits / NULLIF(s.runs, 0) AS credits_per_run
    FROM shape s
    JOIN attributed a USING (query_parameterized_hash)
    ORDER BY a.attributed_credits DESC
    LIMIT 30
)
SELECT query_parameterized_hash, attributed_credits, runs, credits_per_run, distinct_texts, users, sample_user,
       warehouses, sample_warehouse, sample_query_tag, query_type, active_days, exec_hours, avg_exec_s,
       scanned_tb, scan_ratio, max_partitions_total, runs_with_remote_spill,
       LEFT(REGEXP_REPLACE(REGEXP_REPLACE(sample_text, $$'[^']*'$$, $$'?'$$), $$\s+$$, ' '), 300) AS sample_query_redacted
FROM ranked
ORDER BY attributed_credits DESC;

-- [B] Fallback without attribution: fingerprints ranked by estimated credits.
WITH shape AS (
    SELECT query_parameterized_hash,
           SUM(execution_time / 3.6e6 *
               CASE REPLACE(UPPER(warehouse_size), '-', '')
                   WHEN 'XSMALL' THEN 1 WHEN 'SMALL' THEN 2 WHEN 'MEDIUM' THEN 4 WHEN 'LARGE' THEN 8
                   WHEN 'XLARGE' THEN 16 WHEN '2XLARGE' THEN 32 WHEN 'XXLARGE' THEN 32
                   WHEN '3XLARGE' THEN 64 WHEN 'XXXLARGE' THEN 64 WHEN '4XLARGE' THEN 128
                   WHEN '5XLARGE' THEN 256 WHEN '6XLARGE' THEN 512
               END)                                                  AS est_credits,
           COUNT(*)                                                  AS runs,
           COUNT(DISTINCT query_hash)                                AS distinct_texts,
           COUNT(DISTINCT user_name)                                 AS users,
           ANY_VALUE(user_name)                                      AS sample_user,
           COUNT(DISTINCT warehouse_name)                            AS warehouses,
           ANY_VALUE(warehouse_name)                                 AS sample_warehouse,
           ANY_VALUE(query_tag)                                      AS sample_query_tag,
           ANY_VALUE(query_type)                                     AS query_type,
           COUNT(DISTINCT TO_DATE(start_time))                       AS active_days,
           SUM(execution_time) / 3.6e6                             AS exec_hours,
           AVG(execution_time) / 1000                                AS avg_exec_s,
           SUM(bytes_scanned) / POWER(1024, 4)                       AS scanned_tb,
           SUM(partitions_scanned) / NULLIF(SUM(partitions_total), 0) AS scan_ratio,
           MAX(partitions_total)                                     AS max_partitions_total,
           COUNT_IF(bytes_spilled_to_remote_storage > 0)             AS runs_with_remote_spill,
           ANY_VALUE(query_text)                                     AS sample_text
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
    GROUP BY query_parameterized_hash
    ORDER BY est_credits DESC NULLS LAST
    LIMIT 30
)
SELECT query_parameterized_hash, est_credits, runs, est_credits / NULLIF(runs, 0) AS est_credits_per_run,
       distinct_texts, users, sample_user, warehouses, sample_warehouse, sample_query_tag, query_type,
       active_days, exec_hours, avg_exec_s, scanned_tb, scan_ratio, max_partitions_total, runs_with_remote_spill,
       LEFT(REGEXP_REPLACE(REGEXP_REPLACE(sample_text, $$'[^']*'$$, $$'?'$$), $$\s+$$, ' '), 300) AS sample_query_redacted
FROM shape
ORDER BY est_credits DESC;

-- [C] Identical, non-trivial SELECTs executed again and again (each run took > 1 s on the
--     warehouse, so it wasn't served from the result cache). Candidates for caching,
--     materializing, or refreshing less often (SF5).
WITH repeats AS (
    SELECT query_hash,
           COUNT(*)                                          AS runs,
           COUNT(DISTINCT DATE_TRUNC('hour', start_time))    AS distinct_hours,
           COUNT(DISTINCT TO_DATE(start_time))               AS active_days,
           SUM(execution_time) / 3.6e6                     AS exec_hours,
           AVG(execution_time) / 1000                        AS avg_exec_s,
           SUM(execution_time / 3.6e6 *
               CASE REPLACE(UPPER(warehouse_size), '-', '')
                   WHEN 'XSMALL' THEN 1 WHEN 'SMALL' THEN 2 WHEN 'MEDIUM' THEN 4 WHEN 'LARGE' THEN 8
                   WHEN 'XLARGE' THEN 16 WHEN '2XLARGE' THEN 32 WHEN 'XXLARGE' THEN 32
                   WHEN '3XLARGE' THEN 64 WHEN 'XXXLARGE' THEN 64 WHEN '4XLARGE' THEN 128
                   WHEN '5XLARGE' THEN 256 WHEN '6XLARGE' THEN 512
               END)                                          AS est_credits,
           COUNT(DISTINCT user_name)                         AS users,
           ANY_VALUE(user_name)                              AS sample_user,
           ANY_VALUE(warehouse_name)                         AS sample_warehouse,
           ANY_VALUE(query_text)                             AS sample_text
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
      AND query_type = 'SELECT'
      AND execution_time > 1000
    GROUP BY query_hash
    HAVING COUNT(*) >= 10
    ORDER BY est_credits DESC NULLS LAST
    LIMIT 25
)
SELECT query_hash, runs, distinct_hours, active_days, exec_hours, avg_exec_s, est_credits, users,
       sample_user, sample_warehouse,
       LEFT(REGEXP_REPLACE(REGEXP_REPLACE(sample_text, $$'[^']*'$$, $$'?'$$), $$\s+$$, ' '), 300) AS sample_query_redacted
FROM repeats
ORDER BY est_credits DESC;
