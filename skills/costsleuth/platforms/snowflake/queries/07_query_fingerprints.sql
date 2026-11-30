-- costsleuth · snowflake · 07_query_fingerprints.sql
-- Purpose : Recurring workloads. [A]/[B] group queries that differ only in literals
--           (QUERY_PARAMETERIZED_HASH) and rank them by total cost: this is where "cheap queries
--           that run 40,000 times" show up. [C] finds identical heavy SELECTs re-executed many
--           times (result cache not helping). [D] groups workloads whose text embeds unique IDs
--           (UUIDs, timestamps, stage paths), which defeat Snowflake's parameterized hash.
-- Phase   : 3 (Workloads). Patterns: SF4, SF5, SF7, SF16
-- Views   : ACCOUNT_USAGE.QUERY_HISTORY (45 min), QUERY_ATTRIBUTION_HISTORY (8 h)
-- Params  : $QH_DAYS (default = LOOKBACK_DAYS; smaller on large accounts);
--           $QH_FILTER (extra predicate, default TRUE, e.g. warehouse_name IN ('A','B'))
-- Output  : [A]/[B]/[D] <= 30 fingerprints · [C] <= 25 exact-text repeats
-- Notes   : Use [A] with attribution data, [B] without (estimated credits, see 06 Notes).
--           scan_ratio = partitions scanned / total; near 1.0 on large tables = little pruning.
--           Sample text comes from the last full day only, so ranking never reads query text for
--           the whole window. If it's NULL, fetch it with 06 [D] using last_query_id/last_start.
--           Run [D] only when [A]/[B] show many costly fingerprints with runs = 1: it reads query
--           text for the whole window.

-- [A] Fingerprints ranked by attributed credits.
WITH attributed AS (
    SELECT query_parameterized_hash,
           SUM(credits_attributed_compute) AS attributed_credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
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
           SUM(execution_time) / 3.6e6                               AS exec_hours,
           AVG(execution_time) / 1000                                AS avg_exec_s,
           SUM(bytes_scanned) / POWER(1024, 4)                       AS scanned_tb,
           SUM(partitions_scanned) / NULLIF(SUM(partitions_total), 0) AS scan_ratio,
           MAX(partitions_total)                                     AS max_partitions_total,
           COUNT_IF(bytes_spilled_to_remote_storage > 0)             AS runs_with_remote_spill,
           COUNT_IF(UPPER(execution_status) <> 'SUCCESS')            AS failed_runs,
           MAX(start_time)                                           AS last_start,
           MAX_BY(query_id, start_time)                              AS last_query_id
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
      AND ($QH_FILTER)
    GROUP BY query_parameterized_hash
), ranked AS (
    SELECT s.*, a.attributed_credits,
           a.attributed_credits / NULLIF(s.runs, 0) AS credits_per_run
    FROM shape s
    JOIN attributed a ON a.query_parameterized_hash = s.query_parameterized_hash
    ORDER BY a.attributed_credits DESC
    LIMIT 30
), samples AS (
    SELECT query_parameterized_hash, ANY_VALUE(query_text) AS sample_text
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -1, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND query_parameterized_hash IN (SELECT query_parameterized_hash FROM ranked)
    GROUP BY query_parameterized_hash
)
SELECT r.query_parameterized_hash, r.attributed_credits, r.runs, r.credits_per_run, r.distinct_texts,
       r.users, r.sample_user, r.warehouses, r.sample_warehouse, r.sample_query_tag, r.query_type,
       r.active_days, r.exec_hours, r.avg_exec_s, r.scanned_tb, r.scan_ratio, r.max_partitions_total,
       r.runs_with_remote_spill, r.failed_runs, r.last_start, r.last_query_id,
       LEFT(REGEXP_REPLACE(REGEXP_REPLACE(s.sample_text, $$'[^']*'$$, $$'?'$$), $$\s+$$, ' '), 300) AS sample_query_redacted
FROM ranked r
LEFT JOIN samples s ON s.query_parameterized_hash = r.query_parameterized_hash
ORDER BY r.attributed_credits DESC;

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
           SUM(execution_time) / 3.6e6                               AS exec_hours,
           AVG(execution_time) / 1000                                AS avg_exec_s,
           SUM(bytes_scanned) / POWER(1024, 4)                       AS scanned_tb,
           SUM(partitions_scanned) / NULLIF(SUM(partitions_total), 0) AS scan_ratio,
           MAX(partitions_total)                                     AS max_partitions_total,
           COUNT_IF(bytes_spilled_to_remote_storage > 0)             AS runs_with_remote_spill,
           COUNT_IF(UPPER(execution_status) <> 'SUCCESS')            AS failed_runs,
           MAX(start_time)                                           AS last_start,
           MAX_BY(query_id, start_time)                              AS last_query_id
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
      AND ($QH_FILTER)
    GROUP BY query_parameterized_hash
    ORDER BY est_credits DESC NULLS LAST
    LIMIT 30
), samples AS (
    SELECT query_parameterized_hash, ANY_VALUE(query_text) AS sample_text
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -1, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND query_parameterized_hash IN (SELECT query_parameterized_hash FROM shape)
    GROUP BY query_parameterized_hash
)
SELECT r.query_parameterized_hash, r.est_credits, r.runs, r.est_credits / NULLIF(r.runs, 0) AS est_credits_per_run,
       r.distinct_texts, r.users, r.sample_user, r.warehouses, r.sample_warehouse, r.sample_query_tag,
       r.query_type, r.active_days, r.exec_hours, r.avg_exec_s, r.scanned_tb, r.scan_ratio,
       r.max_partitions_total, r.runs_with_remote_spill, r.failed_runs, r.last_start, r.last_query_id,
       LEFT(REGEXP_REPLACE(REGEXP_REPLACE(s.sample_text, $$'[^']*'$$, $$'?'$$), $$\s+$$, ' '), 300) AS sample_query_redacted
FROM shape r
LEFT JOIN samples s ON s.query_parameterized_hash = r.query_parameterized_hash
ORDER BY r.est_credits DESC;

-- [C] Identical, non-trivial SELECTs executed again and again (each run took > 1 s on the
--     warehouse, so it wasn't served from the result cache). Candidates for caching,
--     materializing, or refreshing less often (SF5).
WITH repeats AS (
    SELECT query_hash,
           COUNT(*)                                          AS runs,
           COUNT(DISTINCT DATE_TRUNC('hour', start_time))    AS distinct_hours,
           COUNT(DISTINCT TO_DATE(start_time))               AS active_days,
           SUM(execution_time) / 3.6e6                       AS exec_hours,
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
           MAX(start_time)                                   AS last_start,
           MAX_BY(query_id, start_time)                      AS last_query_id
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
      AND query_type = 'SELECT'
      AND execution_time > 1000
      AND ($QH_FILTER)
    GROUP BY query_hash
    HAVING COUNT(*) >= 10
    ORDER BY est_credits DESC NULLS LAST
    LIMIT 25
), samples AS (
    SELECT query_hash, ANY_VALUE(query_text) AS sample_text
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -1, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND query_hash IN (SELECT query_hash FROM repeats)
    GROUP BY query_hash
)
SELECT r.query_hash, r.runs, r.distinct_hours, r.active_days, r.exec_hours, r.avg_exec_s, r.est_credits,
       r.users, r.sample_user, r.sample_warehouse, r.last_start, r.last_query_id,
       LEFT(REGEXP_REPLACE(REGEXP_REPLACE(s.sample_text, $$'[^']*'$$, $$'?'$$), $$\s+$$, ' '), 300) AS sample_query_redacted
FROM repeats r
LEFT JOIN samples s ON s.query_hash = r.query_hash
ORDER BY r.est_credits DESC;

-- [D] Normalized fingerprints: strips string literals, UUIDs and long hex IDs, numbers (dates,
--     timestamps, IDs inside names and paths) and IN-list lengths from the first 2,000 characters,
--     then groups. Shows only groups that Snowflake's own hash splits into several fingerprints.
WITH norm AS (
    SELECT HASH(
             REGEXP_REPLACE(
               REGEXP_REPLACE(
                 REGEXP_REPLACE(
                   REGEXP_REPLACE(
                     REGEXP_REPLACE(LOWER(LEFT(query_text, 2000)), $$'[^']*'$$, '?'),
                     $$[0-9a-f]{8}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{4}-[0-9a-f]{12}|[0-9a-f]{16,}$$, '?'),
                   $$[0-9]+$$, '?'),
                 $$\(\s*\?(\s*,\s*\?)*\s*\)$$, '(?)'),
               $$\s+$$, ' '))                                   AS normalized_hash,
           query_parameterized_hash, query_id, start_time, user_name, warehouse_name, execution_time,
           execution_time / 3.6e6 *
           CASE REPLACE(UPPER(warehouse_size), '-', '')
               WHEN 'XSMALL' THEN 1 WHEN 'SMALL' THEN 2 WHEN 'MEDIUM' THEN 4 WHEN 'LARGE' THEN 8
               WHEN 'XLARGE' THEN 16 WHEN '2XLARGE' THEN 32 WHEN 'XXLARGE' THEN 32
               WHEN '3XLARGE' THEN 64 WHEN 'XXXLARGE' THEN 64 WHEN '4XLARGE' THEN 128
               WHEN '5XLARGE' THEN 256 WHEN '6XLARGE' THEN 512
           END                                                   AS est_credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
      AND execution_time > 0
      AND ($QH_FILTER)
)
SELECT normalized_hash,
       COUNT(*)                                   AS runs,
       COUNT(DISTINCT query_parameterized_hash)   AS parameterized_hashes,
       SUM(est_credits)                           AS est_credits,
       SUM(execution_time) / 3.6e6                AS exec_hours,
       COUNT(DISTINCT user_name)                  AS users,
       ANY_VALUE(user_name)                       AS sample_user,
       ANY_VALUE(warehouse_name)                  AS sample_warehouse,
       COUNT(DISTINCT TO_DATE(start_time))        AS active_days,
       MAX(start_time)                            AS last_start,
       MAX_BY(query_id, start_time)               AS last_query_id
FROM norm
GROUP BY normalized_hash
HAVING COUNT(DISTINCT query_parameterized_hash) > 1
ORDER BY est_credits DESC NULLS LAST
LIMIT 30;
