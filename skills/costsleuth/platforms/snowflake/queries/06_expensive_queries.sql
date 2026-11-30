-- costsleuth · snowflake · 06_expensive_queries.sql
-- Purpose : The individually most expensive queries, and stored procedures / tasks whose child
--           queries add up. (For "cheap but frequent", use 07.)
-- Phase   : 3 (Workloads). Patterns: SF2, SF3, SF7, SF15
-- Views   : ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY (latency up to 8 h; from mid-Aug 2024;
--           excludes queries <= ~100 ms and idle time), QUERY_HISTORY (45 min)
-- Params  : $LOOKBACK_DAYS (default 30)
-- Output  : [A]/[C] <= 50 queries · [B] <= 25 root queries (procedure calls, task runs)
-- Notes   : Use [A] and [B] when preflight [D] showed attribution data; otherwise [C], which
--           ESTIMATES credits as execution time x the warehouse's credits/hour (Gen1 standard
--           rates). The estimate over-counts concurrent queries (they share the warehouse) and
--           excludes idle time, so use it for ranking, not for totals.

-- [A] Top queries by attributed credits.
WITH top_q AS (
    SELECT query_id, root_query_id, warehouse_name, user_name, query_tag,
           credits_attributed_compute, credits_used_query_acceleration, start_time
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
    ORDER BY credits_attributed_compute DESC
    LIMIT 50
)
SELECT t.query_id,
       t.start_time,
       t.warehouse_name,
       q.warehouse_size,
       t.user_name,
       q.role_name,
       q.query_type,
       t.query_tag,
       t.credits_attributed_compute,
       t.credits_used_query_acceleration,
       q.execution_time / 1000                                        AS exec_s,
       q.bytes_scanned / POWER(1024, 3)                               AS scanned_gb,
       q.partitions_scanned,
       q.partitions_total,
       q.partitions_scanned / NULLIF(q.partitions_total, 0)           AS scan_ratio,
       q.bytes_spilled_to_local_storage  / POWER(1024, 3)             AS local_spill_gb,
       q.bytes_spilled_to_remote_storage / POWER(1024, 3)             AS remote_spill_gb,
       q.query_parameterized_hash,
       t.root_query_id,
       LEFT(REGEXP_REPLACE(REGEXP_REPLACE(q.query_text, $$'[^']*'$$, $$'?'$$), $$\s+$$, ' '), 300) AS query_redacted
FROM top_q t
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q
       ON q.query_id = t.query_id
      AND q.start_time >= DATEADD('day', -$LOOKBACK_DAYS - 1, CURRENT_DATE())
ORDER BY t.credits_attributed_compute DESC;

-- [B] Stored procedures and other parent statements: total credits of all their child queries.
WITH roots AS (
    SELECT root_query_id,
           COUNT(*)                         AS child_queries,
           SUM(credits_attributed_compute)  AS credits,
           ANY_VALUE(warehouse_name)        AS sample_warehouse,
           ANY_VALUE(user_name)             AS user_name,
           MIN(start_time)                  AS first_child_start
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND root_query_id IS NOT NULL
    GROUP BY root_query_id
    ORDER BY credits DESC
    LIMIT 25
)
SELECT r.root_query_id, r.child_queries, r.credits, r.sample_warehouse, r.user_name, r.first_child_start,
       q.query_type AS root_query_type,
       LEFT(REGEXP_REPLACE(REGEXP_REPLACE(q.query_text, $$'[^']*'$$, $$'?'$$), $$\s+$$, ' '), 300) AS root_query_redacted
FROM roots r
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q
       ON q.query_id = r.root_query_id
      AND q.start_time >= DATEADD('day', -$LOOKBACK_DAYS - 1, CURRENT_DATE())
ORDER BY r.credits DESC;

-- [C] Fallback without attribution: top queries by estimated credits.
WITH est AS (
    SELECT query_id, start_time, warehouse_name, warehouse_size, user_name, role_name, query_type, query_tag,
           execution_time, bytes_scanned, partitions_scanned, partitions_total,
           bytes_spilled_to_local_storage, bytes_spilled_to_remote_storage,
           query_parameterized_hash, query_text,
           execution_time / 3.6e6 *
           CASE REPLACE(UPPER(warehouse_size), '-', '')
               WHEN 'XSMALL' THEN 1 WHEN 'SMALL' THEN 2 WHEN 'MEDIUM' THEN 4 WHEN 'LARGE' THEN 8
               WHEN 'XLARGE' THEN 16 WHEN '2XLARGE' THEN 32 WHEN 'XXLARGE' THEN 32
               WHEN '3XLARGE' THEN 64 WHEN 'XXXLARGE' THEN 64 WHEN '4XLARGE' THEN 128
               WHEN '5XLARGE' THEN 256 WHEN '6XLARGE' THEN 512
           END AS est_credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
    ORDER BY est_credits DESC NULLS LAST
    LIMIT 50
)
SELECT query_id, start_time, warehouse_name, warehouse_size, user_name, role_name, query_type, query_tag,
       est_credits,
       execution_time / 1000                                   AS exec_s,
       bytes_scanned / POWER(1024, 3)                          AS scanned_gb,
       partitions_scanned, partitions_total,
       partitions_scanned / NULLIF(partitions_total, 0)        AS scan_ratio,
       bytes_spilled_to_local_storage  / POWER(1024, 3)        AS local_spill_gb,
       bytes_spilled_to_remote_storage / POWER(1024, 3)        AS remote_spill_gb,
       query_parameterized_hash,
       LEFT(REGEXP_REPLACE(REGEXP_REPLACE(query_text, $$'[^']*'$$, $$'?'$$), $$\s+$$, ' '), 300) AS query_redacted
FROM est
ORDER BY est_credits DESC;
