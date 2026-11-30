-- costsleuth · snowflake · 09_serverless_features.sql
-- Purpose : Hidden costs: serverless and background features (auto-clustering, search optimization,
--           materialized views, serverless tasks, Snowpipe, replication, query acceleration, AI
--           services, ...), whether the tables they maintain are actually read, and cloud services.
-- Phase   : 5 (Hidden costs). Patterns: SF8, SF9, SF11, SF18, SF19
-- Views   : ACCOUNT_USAGE.METERING_HISTORY, AUTOMATIC_CLUSTERING_HISTORY, SEARCH_OPTIMIZATION_HISTORY
--           (Enterprise), MATERIALIZED_VIEW_REFRESH_HISTORY (Enterprise), TABLES, ACCESS_HISTORY
--           (Enterprise), PIPE_USAGE_HISTORY, METERING_DAILY_HISTORY, QUERY_HISTORY
-- Params  : $LOOKBACK_DAYS (default 30); $QH_DAYS for [E]/[H]; $TABLE_NAMES for [C]: a quoted,
--           comma-separated list of uppercase fully qualified names from [B]/[G], e.g.
--           'DB.SCHEMA.T1', 'DB.SCHEMA.T2'
-- Output  : [A] <= 50 entities · [B]/[B2] <= 25 tables · [C] one row per table · [D] one row
--           · [E] <= 25 rows · [F] <= 25 pipes · [G] <= 25 dynamic tables · [H] <= 25 warehouses
-- Notes   : Run [A] first; run [B]-[F] only for the service types that matter in [A] / 01 [A].
--           If [B] fails on an Enterprise-only view, remove that UNION branch and note the gap.
--           Some views document CREDITS_USED as VARCHAR, hence ::FLOAT.

-- [A] Non-warehouse credits by service and entity, current vs. previous window.
SELECT service_type,
       entity_type,
       name,
       database_name,
       schema_name,
       SUM(IFF(start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_used, 0)) AS credits,
       SUM(IFF(start_time <  DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_used, 0)) AS prev_credits
FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_HISTORY
WHERE start_time >= DATEADD('day', -2 * $LOOKBACK_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
  AND service_type NOT IN ('WAREHOUSE_METERING', 'WAREHOUSE_METERING_READER')
GROUP BY service_type, entity_type, name, database_name, schema_name
ORDER BY credits DESC
LIMIT 50;

-- [B] Table-maintenance features: cost per table, with table size and how often clustering
--     rewrote the table (times_reclustered >> 1 per month on a churny table is a red flag).
WITH feature_cost AS (
    SELECT 'AUTO_CLUSTERING' AS feature, table_id AS object_id,
           database_name || '.' || schema_name || '.' || table_name AS fq_name,
           SUM(credits_used::FLOAT) AS credits,
           SUM(num_bytes_reclustered) / POWER(1024, 4) AS tb_reclustered
    FROM SNOWFLAKE.ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()) AND start_time < CURRENT_DATE()
    GROUP BY 1, 2, 3
    UNION ALL
    SELECT 'SEARCH_OPTIMIZATION', base_table_id,
           database_name || '.' || schema_name || '.' || base_table_name,
           SUM(credits_used::FLOAT), NULL
    FROM SNOWFLAKE.ACCOUNT_USAGE.SEARCH_OPTIMIZATION_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()) AND start_time < CURRENT_DATE()
    GROUP BY 1, 2, 3
    UNION ALL
    SELECT 'MATERIALIZED_VIEW', table_id,
           database_name || '.' || schema_name || '.' || table_name,
           SUM(credits_used::FLOAT), NULL
    FROM SNOWFLAKE.ACCOUNT_USAGE.MATERIALIZED_VIEW_REFRESH_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()) AND start_time < CURRENT_DATE()
    GROUP BY 1, 2, 3
)
SELECT f.feature,
       UPPER(f.fq_name)                                            AS fq_name,
       f.credits,
       f.tb_reclustered,
       t.bytes / POWER(1024, 4)                                    AS table_tb,
       f.tb_reclustered / NULLIF(t.bytes / POWER(1024, 4), 0)      AS times_reclustered,
       t.row_count,
       t.clustering_key,
       t.auto_clustering_on,
       t.last_altered
FROM feature_cost f
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.TABLES t
       ON t.table_id = f.object_id
      AND t.deleted IS NULL
ORDER BY f.credits DESC
LIMIT 25;

-- [B2] Fallback for [B] when the role can't read TABLES (preflight [F]): table size from
--      TABLE_STORAGE_METRICS instead; clustering key and last-altered aren't available.
WITH feature_cost AS (
    SELECT 'AUTO_CLUSTERING' AS feature, table_id AS object_id,
           database_name || '.' || schema_name || '.' || table_name AS fq_name,
           SUM(credits_used::FLOAT) AS credits,
           SUM(num_bytes_reclustered) / POWER(1024, 4) AS tb_reclustered
    FROM SNOWFLAKE.ACCOUNT_USAGE.AUTOMATIC_CLUSTERING_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()) AND start_time < CURRENT_DATE()
    GROUP BY 1, 2, 3
    UNION ALL
    SELECT 'SEARCH_OPTIMIZATION', base_table_id,
           database_name || '.' || schema_name || '.' || base_table_name,
           SUM(credits_used::FLOAT), NULL
    FROM SNOWFLAKE.ACCOUNT_USAGE.SEARCH_OPTIMIZATION_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()) AND start_time < CURRENT_DATE()
    GROUP BY 1, 2, 3
    UNION ALL
    SELECT 'MATERIALIZED_VIEW', table_id,
           database_name || '.' || schema_name || '.' || table_name,
           SUM(credits_used::FLOAT), NULL
    FROM SNOWFLAKE.ACCOUNT_USAGE.MATERIALIZED_VIEW_REFRESH_HISTORY
    WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()) AND start_time < CURRENT_DATE()
    GROUP BY 1, 2, 3
)
SELECT f.feature,
       UPPER(f.fq_name)                                            AS fq_name,
       f.credits,
       f.tb_reclustered,
       m.active_bytes / POWER(1024, 4)                             AS table_tb,
       f.tb_reclustered / NULLIF(m.active_bytes / POWER(1024, 4), 0) AS times_reclustered
FROM feature_cost f
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.TABLE_STORAGE_METRICS m
       ON m.id = f.object_id
ORDER BY f.credits DESC
LIMIT 25;

-- [C] Are those tables read? (Enterprise: ACCESS_HISTORY.) Matched by NAME, not ID, because
--     CREATE OR REPLACE gives a table a new ID. Reads include ETL reads; check who reads.
WITH acc AS (
    SELECT ah.query_id, ah.user_name, ah.query_start_time, UPPER(o.value:"objectName"::STRING) AS fq_name
    FROM SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY ah,
         LATERAL FLATTEN(input => ah.base_objects_accessed) o
    WHERE ah.query_start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND ah.query_start_time <  CURRENT_DATE()
      AND UPPER(o.value:"objectName"::STRING) IN ($TABLE_NAMES)
    UNION ALL
    SELECT ah.query_id, ah.user_name, ah.query_start_time, UPPER(o.value:"objectName"::STRING)
    FROM SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY ah,
         LATERAL FLATTEN(input => ah.direct_objects_accessed) o
    WHERE ah.query_start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND ah.query_start_time <  CURRENT_DATE()
      AND UPPER(o.value:"objectName"::STRING) IN ($TABLE_NAMES)
)
SELECT fq_name,
       COUNT(DISTINCT query_id)                   AS read_queries,
       COUNT(DISTINCT TO_DATE(query_start_time))  AS read_days,
       COUNT(DISTINCT user_name)                  AS distinct_readers,
       ARRAY_AGG(DISTINCT user_name)              AS readers,
       MAX(query_start_time)                      AS last_read
FROM acc
GROUP BY fq_name
ORDER BY read_queries DESC;

-- [D] Cloud services (SF11): billed only above 10% of daily warehouse compute.
WITH daily AS (
    SELECT usage_date,
           SUM(IFF(service_type = 'WAREHOUSE_METERING', credits_used_compute, 0)) AS warehouse_compute,
           SUM(credits_used_cloud_services)                                         AS cloud_services,
           SUM(credits_adjustment_cloud_services)                                   AS adjustment
    FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_DAILY_HISTORY
    WHERE usage_date >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND usage_date <  CURRENT_DATE()
    GROUP BY usage_date
)
SELECT SUM(warehouse_compute)                                AS warehouse_compute,
       SUM(cloud_services)                                   AS cloud_services,
       SUM(cloud_services) / NULLIF(SUM(warehouse_compute), 0) AS cs_ratio,
       SUM(cloud_services + adjustment)                      AS cloud_services_billed,
       COUNT_IF(cloud_services + adjustment > 0.01)          AS days_with_billed_cs,
       MAX(cloud_services / NULLIF(warehouse_compute, 0))    AS worst_day_ratio
FROM daily;

-- [E] What consumes cloud services (run only if [D] shows material billed cloud services):
--     typically huge volumes of tiny queries, heavy compilation, metadata/SHOW calls, COPY listing.
SELECT query_type,
       user_name,
       COUNT(*)                                   AS queries,
       SUM(credits_used_cloud_services)           AS cloud_services_credits,
       AVG(compilation_time) / 1000               AS avg_compile_s,
       COUNT_IF(warehouse_size IS NULL)           AS queries_without_warehouse
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
GROUP BY query_type, user_name
ORDER BY cloud_services_credits DESC
LIMIT 25;

-- [F] Snowpipe efficiency: many tiny files cost more per GB loaded.
SELECT pipe_name,
       SUM(credits_used)                                          AS credits,
       SUM(files_inserted::NUMBER)                                AS files,
       SUM(bytes_inserted) / POWER(1024, 3)                       AS gb_inserted,
       SUM(bytes_billed)   / POWER(1024, 3)                       AS gb_billed,
       SUM(bytes_inserted) / NULLIF(SUM(files_inserted::NUMBER), 0) / POWER(1024, 2) AS avg_file_mb,
       SUM(credits_used) / NULLIF(SUM(bytes_inserted) / POWER(1024, 3), 0) AS credits_per_gb
FROM SNOWFLAKE.ACCOUNT_USAGE.PIPE_USAGE_HISTORY
WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
GROUP BY pipe_name
ORDER BY credits DESC
LIMIT 25;

-- [G] Dynamic tables (SF18): refreshes, how they refresh, and what they cost. Dynamic tables refresh
--     on a user warehouse, so their cost sits inside warehouse spend: credits come from joining
--     QUERY_ATTRIBUTION_HISTORY on QUERY_ID (without it, use refresh_hours x credits/hour).
--     NO_DATA refreshes use cloud services only. Check reads with [C] (pass the qualified names).
WITH r AS (
    SELECT qualified_name, query_id, state, refresh_action, refresh_trigger, target_lag_sec,
           refresh_start_time, refresh_end_time
    FROM SNOWFLAKE.ACCOUNT_USAGE.DYNAMIC_TABLE_REFRESH_HISTORY
    WHERE refresh_start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
      AND refresh_start_time <  CURRENT_DATE()
)
SELECT r.qualified_name,
       COUNT(*)                                                                  AS refreshes,
       COUNT_IF(r.refresh_action = 'FULL')                                       AS full_refreshes,
       COUNT_IF(r.refresh_action IN ('INCREMENTAL', 'CUSTOM_INCREMENTAL'))       AS incremental_refreshes,
       COUNT_IF(r.refresh_action = 'NO_DATA')                                    AS no_data_refreshes,
       COUNT_IF(r.state IN ('FAILED', 'UPSTREAM_FAILED', 'CANCELLED'))           AS failed_refreshes,
       MIN(r.target_lag_sec)                                                     AS target_lag_sec,
       SUM(DATEDIFF('second', r.refresh_start_time, r.refresh_end_time)) / 3600  AS refresh_hours,
       SUM(a.credits_attributed_compute)                                         AS attributed_credits
FROM r
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.QUERY_ATTRIBUTION_HISTORY a
       ON a.query_id = r.query_id
      AND a.start_time >= DATEADD('day', -$LOOKBACK_DAYS - 1, CURRENT_DATE())
GROUP BY r.qualified_name
ORDER BY attributed_credits DESC NULLS LAST, refresh_hours DESC
LIMIT 25;

-- [H] Query Acceleration Service (SF19): QAS credits per warehouse next to what was accelerated.
--     Both sides cover $QH_DAYS so they compare like for like (09 [A] has the full-window credits).
WITH qas AS (
    SELECT warehouse_name, SUM(credits_used) AS qas_credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_ACCELERATION_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
    GROUP BY warehouse_name
), accelerated AS (
    SELECT warehouse_name,
           COUNT(*)                                                    AS accelerated_queries,
           COUNT(DISTINCT query_parameterized_hash)                    AS accelerated_fingerprints,
           SUM(query_acceleration_bytes_scanned) / POWER(1024, 4)      AS qas_tb_scanned,
           SUM(execution_time) / 3.6e6                                 AS accelerated_exec_hours,
           MEDIAN(query_acceleration_upper_limit_scale_factor)         AS median_upper_limit_scale_factor
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND query_acceleration_partitions_scanned > 0
    GROUP BY warehouse_name
)
SELECT q.warehouse_name, q.qas_credits, a.accelerated_queries, a.accelerated_fingerprints,
       a.qas_tb_scanned, a.accelerated_exec_hours, a.median_upper_limit_scale_factor
FROM qas q
LEFT JOIN accelerated a ON a.warehouse_name = q.warehouse_name
ORDER BY q.qas_credits DESC
LIMIT 25;
