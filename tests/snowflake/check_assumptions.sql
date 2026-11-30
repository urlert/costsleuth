-- costsleuth · snowflake · tests/check_assumptions.sql
-- Purpose : Check, on a real account, the assumptions the queries make that Snowflake's docs don't
--           state. Read-only, covers the last 1-7 days, safe to run as COSTSLEUTH_RO. The output holds
--           query types, counts and tool names, not business data: paste it into an issue or PR.
-- Run     : snow sql -c costsleuth --stdin < tests/snowflake/check_assumptions.sql
--           (one statement fails if SESSIONS isn't granted. That's expected and fine.)

-- [A] Is WAREHOUSE_SIZE NULL for statements that didn't use a warehouse (SHOW, metadata, result-cache
--     hits)? Queries 04/05/06/07 filter on "warehouse_size IS NOT NULL" to keep work that ran on a
--     warehouse. Expect SHOW/DESCRIBE etc. with size_is_null = TRUE. This also shows the exact
--     QUERY_TYPE strings (08 assumes CREATE_TABLE_AS_SELECT, MERGE and INSERT).
SELECT query_type,
       warehouse_size IS NULL                  AS size_is_null,
       warehouse_name IS NULL                  AS warehouse_is_null,
       COUNT(*)                                AS queries,
       ROUND(AVG(execution_time))              AS avg_exec_ms,
       ROUND(AVG(bytes_scanned) / 1024 / 1024) AS avg_scanned_mb
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -1, CURRENT_DATE())
GROUP BY 1, 2, 3
ORDER BY queries DESC
LIMIT 60;

-- [B] dbt detection (08): does the dbt comment survive in QUERY_TEXT (with node_id), or is only a
--     query tag set? Which query types do dbt runs produce?
SELECT query_type,
       COUNT(*)                                    AS queries,
       COUNT_IF(query_text ILIKE '%"node_id"%')    AS with_node_id,
       COUNT_IF(query_tag ILIKE '%dbt%')           AS with_dbt_tag,
       COUNT_IF(query_text ILIKE '%dbt_tmp%')      AS with_dbt_tmp
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
WHERE start_time >= DATEADD('day', -7, CURRENT_DATE())
  AND (query_text ILIKE '%"app": "dbt"%' OR query_text ILIKE '%"app":"dbt"%'
       OR query_tag ILIKE '%dbt%' OR query_text ILIKE '%dbt_tmp%')
GROUP BY 1
ORDER BY queries DESC
LIMIT 30;

-- [C] Attribution coverage (02, 06, 07): how much warehouse compute is attributed to queries,
--     and are any hours missing attribution (Adaptive Warehouses, latency)?
SELECT warehouse_name,
       SUM(credits_used_compute)                                     AS credits_compute,
       SUM(credits_attributed_compute_queries)                       AS credits_attributed,
       COUNT_IF(credits_used_compute > 0
                AND credits_attributed_compute_queries IS NULL)      AS hours_missing_attribution
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE start_time >= DATEADD('day', -7, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
GROUP BY 1
ORDER BY credits_compute DESC
LIMIT 20;

-- [D] Does the flow operator work through your tool, and which SHOW WAREHOUSES columns exist
--     (03 selects "generation" and "resource_constraint")? One row is enough.
SHOW WAREHOUSES ->> SELECT * FROM $1 LIMIT 1;

-- [E] Optional, needs SECURITY_VIEWER: is SESSIONS.CLIENT_ENVIRONMENT JSON with an APPLICATION key (04 [D])?
SELECT client_application_id,
       TRY_PARSE_JSON(client_environment):APPLICATION::STRING AS application,
       COUNT(*)                                               AS sessions
FROM SNOWFLAKE.ACCOUNT_USAGE.SESSIONS
WHERE created_on >= DATEADD('day', -1, CURRENT_DATE())
GROUP BY 1, 2
ORDER BY sessions DESC
LIMIT 20;
