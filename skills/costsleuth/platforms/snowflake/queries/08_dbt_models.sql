-- costsleuth · snowflake · 08_dbt_models.sql
-- Purpose : Cost per dbt model/test/snapshot, how each is materialized (full rebuild vs. incremental),
--           how often it runs, and how much it scans and writes per run.
-- Phase   : 4 (Pipeline patterns). Patterns: SF6, SF7, SF12 (write-only models), SF13
-- Views   : ACCOUNT_USAGE.QUERY_HISTORY (45 min), QUERY_ATTRIBUTION_HISTORY (8 h) for [B]
-- Params  : $QH_DAYS (query-history window; default = LOOKBACK_DAYS, smaller on large accounts);
--           $QH_FILTER for [A]/[B] (default TRUE; on large accounts narrow it, e.g.
--           user_name = 'DBT_SVC' or warehouse_name = 'TRANSFORM_WH', because detection scans
--           query text); $MODEL_IDENTIFIER for [C] (a node_id such as model.my_project.fct_orders,
--           or a table name)
-- Output  : [A] <= 40 models · [B] <= 40 models (attributed credits) · [C] <= 60 runs of one model
-- Notes   : Detection: dbt adds a JSON comment ({"app": "dbt", ..., "node_id": "model.x.y"}) to every
--           query; on Snowflake it is APPENDED at the end of the query by default. Projects that
--           disabled or changed the comment may be found by QUERY_TAG instead, or not at all. Then
--           report it as a data gap, or search query text for "__dbt_tmp" (incremental temp
--           relations) and "create or replace transient table" from the dbt service user.
--           Full rebuild = CREATE_TABLE_AS_SELECT (dbt `table` models, or incremental runs with
--           --full-refresh). Incremental = MERGE (unique_key) or INSERT (no unique_key).
--           est_credits = exec time x credits/hour: dbt runs models in parallel threads on one
--           warehouse, so estimates OVER-count; rank with [A], size with [B] when available.

-- [A] Per-model profile (estimated credits).
WITH dbt AS (
    SELECT query_id, start_time, warehouse_name, warehouse_size, query_type, execution_time,
           bytes_scanned, bytes_written, rows_inserted, rows_updated, partitions_scanned, partitions_total,
           REGEXP_SUBSTR(query_text, $$"node_id":\s*"([^"]+)"$$, 1, 1, 'e', 1) AS node_id,
           COALESCE(
               REGEXP_SUBSTR(query_text, $$create\s+(or\s+replace\s+)?(transient\s+)?table\s+([A-Za-z0-9_."]+)$$, 1, 1, 'ie', 3),
               REGEXP_SUBSTR(query_text, $$merge\s+into\s+([A-Za-z0-9_."]+)$$, 1, 1, 'ie', 1),
               REGEXP_SUBSTR(query_text, $$insert\s+(overwrite\s+)?into\s+([A-Za-z0-9_."]+)$$, 1, 1, 'ie', 2)
           ) AS target_relation,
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
      AND ($QH_FILTER)
      AND (query_text ILIKE '%"app": "dbt"%' OR query_text ILIKE '%"app":"dbt"%' OR query_tag ILIKE '%dbt%')
)
SELECT COALESCE(node_id, target_relation, '(unidentified)')                         AS model,
       COALESCE(SPLIT_PART(node_id, '.', 1), 'unknown')                             AS node_type,
       ARRAY_AGG(DISTINCT query_type) WITHIN GROUP (ORDER BY query_type)            AS query_types,
       COUNT_IF(query_type = 'CREATE_TABLE_AS_SELECT')                              AS full_rebuilds,
       COUNT_IF(query_type IN ('MERGE', 'INSERT'))                                  AS incremental_runs,
       COUNT(DISTINCT TO_DATE(start_time))                                          AS active_days,
       SUM(est_credits)                                                             AS est_credits,
       SUM(execution_time) / 3.6e6                                                  AS exec_hours,
       AVG(IFF(query_type IN ('CREATE_TABLE_AS_SELECT', 'MERGE', 'INSERT'),
               COALESCE(rows_inserted, 0) + COALESCE(rows_updated, 0), NULL))       AS avg_rows_written_per_run,
       AVG(IFF(query_type IN ('CREATE_TABLE_AS_SELECT', 'MERGE', 'INSERT'),
               bytes_scanned, NULL)) / POWER(1024, 3)                               AS avg_scanned_gb_per_run,
       SUM(partitions_scanned) / NULLIF(SUM(partitions_total), 0)                   AS scan_ratio,
       ANY_VALUE(target_relation)                                                   AS sample_target_relation,
       ANY_VALUE(warehouse_name)                                                    AS warehouse_name,
       MODE(warehouse_size)                                                         AS warehouse_size,
       MAX(start_time)                                                              AS last_run
FROM dbt
GROUP BY model, node_type
ORDER BY est_credits DESC NULLS LAST
LIMIT 40;

-- [B] Attributed credits per model (needs QUERY_ATTRIBUTION_HISTORY; excludes idle time).
WITH dbt AS (
    SELECT query_id,
           COALESCE(
               REGEXP_SUBSTR(query_text, $$"node_id":\s*"([^"]+)"$$, 1, 1, 'e', 1),
               REGEXP_SUBSTR(query_text, $$create\s+(or\s+replace\s+)?(transient\s+)?table\s+([A-Za-z0-9_."]+)$$, 1, 1, 'ie', 3),
               REGEXP_SUBSTR(query_text, $$merge\s+into\s+([A-Za-z0-9_."]+)$$, 1, 1, 'ie', 1),
               REGEXP_SUBSTR(query_text, $$insert\s+(overwrite\s+)?into\s+([A-Za-z0-9_."]+)$$, 1, 1, 'ie', 2),
               '(unidentified)'
           ) AS model
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND ($QH_FILTER)
      AND (query_text ILIKE '%"app": "dbt"%' OR query_text ILIKE '%"app":"dbt"%' OR query_tag ILIKE '%dbt%')
)
SELECT d.model,
       SUM(a.credits_attributed_compute)                                       AS attributed_credits,
       RATIO_TO_REPORT(SUM(a.credits_attributed_compute)) OVER ()              AS share_of_dbt
FROM dbt d
JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY a
  ON a.query_id = d.query_id
 AND a.start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
GROUP BY d.model
ORDER BY attributed_credits DESC
LIMIT 40;

-- [C] Run history of ONE model: does each run rebuild everything? (rows written vs. table size,
--     bytes scanned per run, growth over time, partitions pruned). Feeds the SF6 estimate.
SELECT start_time,
       query_type,
       warehouse_size,
       execution_time / 1000                                 AS exec_s,
       rows_inserted,
       rows_updated,
       bytes_scanned / POWER(1024, 3)                        AS scanned_gb,
       bytes_written / POWER(1024, 3)                        AS written_gb,
       partitions_scanned,
       partitions_total,
       partitions_scanned / NULLIF(partitions_total, 0)      AS scan_ratio
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
  AND query_text ILIKE '%$MODEL_IDENTIFIER%'
  AND query_type IN ('CREATE_TABLE_AS_SELECT', 'MERGE', 'INSERT', 'DELETE', 'UPDATE')
ORDER BY start_time DESC
LIMIT 60;
