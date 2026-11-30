-- costsleuth · snowflake · 11_unused_tables.sql
-- Purpose : Large tables nobody reads (storage you can drop) and tables that are written but never
--           read (pipelines producing data nobody uses: storage AND compute you can stop).
-- Phase   : 6 (Storage). Patterns: SF12 (and SF6 for write-only dbt models)
-- Views   : ACCOUNT_USAGE.TABLE_STORAGE_METRICS, TABLES, ACCESS_HISTORY (Enterprise Edition)
-- Params  : $UNUSED_DAYS (default 90; ACCESS_HISTORY keeps 365 days); $MIN_TABLE_GB (default 10)
-- Output  : [A]/[A2] <= 50 tables with no reads in the window · [B] Standard Edition fallback, <= 50
-- Notes   : This is the heaviest query in the suite (it flattens ACCESS_HISTORY). On large accounts,
--           start with $UNUSED_DAYS = 30. Tables are matched by NAME: CREATE OR REPLACE gives a table
--           a new ID each run, so ID matching would flag every rebuilt dbt table as unused.
--           ACCESS_HISTORY doesn't log failed queries. A table read only by another unused
--           pipeline still counts as read, and "no reads" never proves a table is safe to drop:
--           confirm with owners (it may back a yearly report, a restore plan or a legal hold).

-- [A] Enterprise: no reads in the window.
WITH big AS (
    SELECT UPPER(m.table_catalog || '.' || m.table_schema || '.' || m.table_name) AS fq_name,
           m.is_transient,
           m.active_bytes / POWER(1024, 3)                                         AS active_gb,
           (m.time_travel_bytes + m.failsafe_bytes) / POWER(1024, 3)               AS tt_failsafe_gb,
           t.table_type,
           t.created,
           t.last_altered,
           t.table_owner
    FROM SNOWFLAKE.ACCOUNT_USAGE.TABLE_STORAGE_METRICS m
    JOIN SNOWFLAKE.ACCOUNT_USAGE.TABLES t
      ON t.table_id = m.id
    WHERE m.deleted = FALSE
      AND t.deleted IS NULL
      AND t.table_type = 'BASE TABLE'
      AND m.active_bytes >= $MIN_TABLE_GB * POWER(1024, 3)
), reads AS (
    SELECT UPPER(o.value:"objectName"::STRING)   AS fq_name,
           COUNT(DISTINCT ah.query_id)          AS read_queries,
           MAX(ah.query_start_time)             AS last_read
    FROM SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY ah,
         LATERAL FLATTEN(input => ah.base_objects_accessed) o
    WHERE ah.query_start_time >= DATEADD('day', -$UNUSED_DAYS, CURRENT_DATE())
      AND UPPER(o.value:"objectName"::STRING) IN (SELECT fq_name FROM big)
    GROUP BY 1
), writes AS (
    SELECT UPPER(o.value:"objectName"::STRING)   AS fq_name,
           COUNT(DISTINCT ah.query_id)          AS write_queries,
           MAX(ah.query_start_time)             AS last_write
    FROM SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY ah,
         LATERAL FLATTEN(input => ah.objects_modified) o
    WHERE ah.query_start_time >= DATEADD('day', -$UNUSED_DAYS, CURRENT_DATE())
      AND UPPER(o.value:"objectName"::STRING) IN (SELECT fq_name FROM big)
    GROUP BY 1
)
SELECT b.fq_name,
       IFF(w.fq_name IS NULL, 'UNUSED (no reads, no writes)', 'WRITE-ONLY (written, never read)') AS status,
       b.active_gb,
       b.tt_failsafe_gb,
       b.is_transient,
       b.created,
       b.last_altered,
       w.write_queries,
       w.last_write,
       b.table_owner
FROM big b
LEFT JOIN reads  r ON r.fq_name = b.fq_name
LEFT JOIN writes w ON w.fq_name = b.fq_name
WHERE r.fq_name IS NULL
ORDER BY b.active_gb DESC
LIMIT 50;

-- [A2] Same as [A] when the role can't read TABLES (preflight [F]): candidates come from
--      TABLE_STORAGE_METRICS only, so views/other object types can't be excluded by type and
--      last-altered/owner aren't shown.
WITH big AS (
    SELECT UPPER(m.table_catalog || '.' || m.table_schema || '.' || m.table_name) AS fq_name,
           m.is_transient,
           m.active_bytes / POWER(1024, 3)                                         AS active_gb,
           (m.time_travel_bytes + m.failsafe_bytes) / POWER(1024, 3)               AS tt_failsafe_gb,
           m.table_created
    FROM SNOWFLAKE.ACCOUNT_USAGE.TABLE_STORAGE_METRICS m
    WHERE m.deleted = FALSE
      AND m.active_bytes >= $MIN_TABLE_GB * POWER(1024, 3)
), reads AS (
    SELECT UPPER(o.value:"objectName"::STRING)   AS fq_name,
           COUNT(DISTINCT ah.query_id)          AS read_queries
    FROM SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY ah,
         LATERAL FLATTEN(input => ah.base_objects_accessed) o
    WHERE ah.query_start_time >= DATEADD('day', -$UNUSED_DAYS, CURRENT_DATE())
      AND UPPER(o.value:"objectName"::STRING) IN (SELECT fq_name FROM big)
    GROUP BY 1
), writes AS (
    SELECT UPPER(o.value:"objectName"::STRING)   AS fq_name,
           COUNT(DISTINCT ah.query_id)          AS write_queries,
           MAX(ah.query_start_time)             AS last_write
    FROM SNOWFLAKE.ACCOUNT_USAGE.ACCESS_HISTORY ah,
         LATERAL FLATTEN(input => ah.objects_modified) o
    WHERE ah.query_start_time >= DATEADD('day', -$UNUSED_DAYS, CURRENT_DATE())
      AND UPPER(o.value:"objectName"::STRING) IN (SELECT fq_name FROM big)
    GROUP BY 1
)
SELECT b.fq_name,
       IFF(w.fq_name IS NULL, 'UNUSED (no reads, no writes)', 'WRITE-ONLY (written, never read)') AS status,
       b.active_gb,
       b.tt_failsafe_gb,
       b.is_transient,
       b.table_created,
       w.write_queries,
       w.last_write
FROM big b
LEFT JOIN reads  r ON r.fq_name = b.fq_name
LEFT JOIN writes w ON w.fq_name = b.fq_name
WHERE r.fq_name IS NULL
ORDER BY b.active_gb DESC
LIMIT 50;

-- [B] Standard Edition fallback (no ACCESS_HISTORY): large tables not modified in the window.
--     Reads are invisible here, so this is LOW confidence: list as "confirm with owners".
SELECT UPPER(m.table_catalog || '.' || m.table_schema || '.' || m.table_name) AS fq_name,
       m.active_bytes / POWER(1024, 3)                                         AS active_gb,
       (m.time_travel_bytes + m.failsafe_bytes) / POWER(1024, 3)               AS tt_failsafe_gb,
       m.is_transient,
       t.created,
       t.last_altered,
       t.table_owner
FROM SNOWFLAKE.ACCOUNT_USAGE.TABLE_STORAGE_METRICS m
JOIN SNOWFLAKE.ACCOUNT_USAGE.TABLES t
  ON t.table_id = m.id
WHERE m.deleted = FALSE
  AND t.deleted IS NULL
  AND t.table_type = 'BASE TABLE'
  AND m.active_bytes >= $MIN_TABLE_GB * POWER(1024, 3)
  AND t.last_altered < DATEADD('day', -$UNUSED_DAYS, CURRENT_DATE())
ORDER BY active_gb DESC
LIMIT 50;
