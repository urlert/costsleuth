-- costsleuth · snowflake · 10_storage.sql
-- Purpose : Where storage goes: by database (with growth), and the largest tables split into
--           active / Time Travel / Fail-safe / clone-retained bytes, with retention settings.
-- Phase   : 6 (Storage). Patterns: SF12, SF13
-- Views   : ACCOUNT_USAGE.DATABASE_STORAGE_USAGE_HISTORY (3 h), TABLE_STORAGE_METRICS (90 min),
--           TABLES (90 min)
-- Params  : $LOOKBACK_DAYS (default 30) for [A]
-- Output  : [A] <= 30 databases · [B]/[B2] <= 50 tables · [C] <= 30 table names
-- Notes   : [B] reads a current-state snapshot, so it has no time bound (safety.md §3 exception).
--           It includes dropped tables still billed for Time Travel / Fail-safe (deleted = TRUE).
--           Churn signal: (time_travel + failsafe) / active >> 1 means the table is rewritten often
--           (e.g. CREATE OR REPLACE every run) and pays for every old copy for retention + 7 days.

-- [A] Storage by database: average over the window, first vs. last day.
SELECT database_name,
       AVG(average_database_bytes + COALESCE(average_failsafe_bytes, 0)) / POWER(1024, 4) AS avg_total_tb,
       MIN_BY(average_database_bytes, usage_date) / POWER(1024, 4)                       AS first_day_db_tb,
       MAX_BY(average_database_bytes, usage_date) / POWER(1024, 4)                       AS last_day_db_tb,
       MAX_BY(average_failsafe_bytes, usage_date) / POWER(1024, 4)                       AS last_day_failsafe_tb,
       MAX(deleted)                                                                      AS dropped_at
FROM SNOWFLAKE.ACCOUNT_USAGE.DATABASE_STORAGE_USAGE_HISTORY
WHERE usage_date >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
  AND usage_date <  CURRENT_DATE()
GROUP BY database_name
ORDER BY avg_total_tb DESC
LIMIT 30;

-- [B] Largest tables by billable bytes, with churn and retention settings.
SELECT m.table_catalog || '.' || m.table_schema || '.' || m.table_name                AS fq_name,
       m.id                                                                            AS table_id,
       m.is_transient,
       m.deleted,
       m.table_dropped,
       m.active_bytes             / POWER(1024, 4)                                     AS active_tb,
       m.time_travel_bytes        / POWER(1024, 4)                                     AS time_travel_tb,
       m.failsafe_bytes           / POWER(1024, 4)                                     AS failsafe_tb,
       m.retained_for_clone_bytes / POWER(1024, 4)                                     AS clone_retained_tb,
       (m.active_bytes + m.time_travel_bytes + m.failsafe_bytes + m.retained_for_clone_bytes)
                                  / POWER(1024, 4)                                     AS total_tb,
       (m.time_travel_bytes + m.failsafe_bytes) / NULLIF(m.active_bytes, 0)            AS churn_ratio,
       t.table_type,
       t.retention_time                                                                AS time_travel_days,
       t.created,
       t.last_altered,
       t.table_owner
FROM SNOWFLAKE.ACCOUNT_USAGE.TABLE_STORAGE_METRICS m
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.TABLES t
       ON t.table_id = m.id
ORDER BY total_tb DESC
LIMIT 50;

-- [B2] Fallback for [B] when the role can't read TABLES (preflight [F]): the storage split only;
--      Time Travel retention days, table type and last-altered aren't available.
SELECT m.table_catalog || '.' || m.table_schema || '.' || m.table_name                AS fq_name,
       m.id                                                                            AS table_id,
       m.is_transient,
       m.deleted,
       m.table_created,
       m.table_dropped,
       m.active_bytes             / POWER(1024, 4)                                     AS active_tb,
       m.time_travel_bytes        / POWER(1024, 4)                                     AS time_travel_tb,
       m.failsafe_bytes           / POWER(1024, 4)                                     AS failsafe_tb,
       m.retained_for_clone_bytes / POWER(1024, 4)                                     AS clone_retained_tb,
       (m.active_bytes + m.time_travel_bytes + m.failsafe_bytes + m.retained_for_clone_bytes)
                                  / POWER(1024, 4)                                     AS total_tb,
       (m.time_travel_bytes + m.failsafe_bytes) / NULLIF(m.active_bytes, 0)            AS churn_ratio
FROM SNOWFLAKE.ACCOUNT_USAGE.TABLE_STORAGE_METRICS m
ORDER BY total_tb DESC
LIMIT 50;

-- [C] Churn by table NAME: every CREATE OR REPLACE leaves the previous copy behind as a dropped
--     table that is still billed for Time Travel (+ Fail-safe if permanent). Many dropped versions of
--     one name = a table rebuilt on a schedule (typically a dbt `table` model or ETL job).
SELECT UPPER(table_catalog || '.' || table_schema || '.' || table_name)                  AS fq_name,
       COUNT(*)                                                                         AS versions,
       COUNT_IF(deleted)                                                                AS dropped_versions,
       MAX(IFF(deleted, NULL, is_transient))                                            AS live_is_transient,
       SUM(IFF(deleted, 0, active_bytes)) / POWER(1024, 4)                              AS live_active_tb,
       SUM(time_travel_bytes) / POWER(1024, 4)                                          AS time_travel_tb_all_versions,
       SUM(failsafe_bytes) / POWER(1024, 4)                                             AS failsafe_tb_all_versions,
       SUM(time_travel_bytes + failsafe_bytes) / NULLIF(SUM(IFF(deleted, 0, active_bytes)), 0) AS churn_ratio
FROM SNOWFLAKE.ACCOUNT_USAGE.TABLE_STORAGE_METRICS
GROUP BY 1
HAVING COUNT_IF(deleted) > 0
ORDER BY SUM(time_travel_bytes + failsafe_bytes) DESC
LIMIT 30;
