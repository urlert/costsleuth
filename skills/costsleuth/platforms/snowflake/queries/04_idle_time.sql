-- costsleuth · snowflake · 04_idle_time.sql
-- Purpose : For ONE warehouse with material idle credits (from 02): when is it idle, what would a
--           lower AUTO_SUSPEND save (simulated on real query arrival gaps), and who keeps it awake.
-- Phase   : 2 (Compute resources). Patterns: SF1, SF4, SF14
-- Views   : ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY, QUERY_HISTORY, SESSIONS (optional [D])
-- Params  : $LOOKBACK_DAYS (default 30) for [A]; $QH_DAYS (query-history window, default =
--           LOOKBACK_DAYS; smaller on large accounts) for [B]-[D]; $WAREHOUSE_NAME (exact name
--           from 02); $CURRENT_AUTO_SUSPEND_S (from 03; use 86400 if it never suspends)
-- Output  : [A] <= 48 rows (hour of day x weekday/weekend) · [B] one row per AUTO_SUSPEND candidate
--           · [C] <= 25 query fingerprints · [D] <= 25 client/user rows
-- Notes   : [B] covers $QH_DAYS days: scale it by 30 / QH_DAYS for monthly figures. It models a
--           single-cluster warehouse: a gap between busy periods is billed up to the AUTO_SUSPEND
--           value, then the warehouse suspends; each resume bills a 60 s minimum.
--           Convert: idle_hours x credits/hour(size). Extra resumes vs. current x 60 s x credits/hour
--           is the worst-case resume penalty (use it for the low end of savings).
--           "warehouse_size IS NOT NULL" keeps statements that ran on the warehouse (result-cache
--           hits and metadata-only statements are expected to have no size). If that assumption
--           fails, gaps shrink and savings are UNDER-estimated (conservative).

-- [A] Idle profile by hour of day, weekdays vs. weekends.
SELECT IFF(DAYOFWEEKISO(start_time) >= 6, 'weekend', 'weekday')                 AS day_type,
       HOUR(start_time)                                                          AS hour_of_day,
       COUNT(DISTINCT TO_DATE(start_time))                                       AS days_running_this_hour,
       SUM(credits_used_compute)                                                 AS credits_compute,
       SUM(credits_attributed_compute_queries)                                   AS credits_attributed,
       SUM(credits_used_compute) - SUM(credits_attributed_compute_queries)       AS idle_credits
FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
WHERE warehouse_name = '$WAREHOUSE_NAME'
  AND start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
  AND credits_used_compute > 0
GROUP BY day_type, hour_of_day
ORDER BY day_type, hour_of_day;

-- [B] AUTO_SUSPEND simulation on actual gaps between busy periods.
WITH q AS (
    SELECT start_time, end_time
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE warehouse_name = '$WAREHOUSE_NAME'
      AND start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
), running AS (
    SELECT start_time, end_time,
           MAX(end_time) OVER (ORDER BY start_time, end_time
                               ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS busy_until_incl
    FROM q
), busy AS (
    -- busy_until = latest end time of everything that started before this query
    SELECT start_time,
           LAG(busy_until_incl) OVER (ORDER BY start_time, end_time) AS busy_until
    FROM running
), gaps AS (
    SELECT DATEDIFF('second', busy_until, start_time) AS gap_s
    FROM busy
    WHERE busy_until IS NOT NULL
      AND start_time > busy_until
), candidates AS (
    SELECT DISTINCT column1 AS auto_suspend_s
    FROM VALUES ($CURRENT_AUTO_SUSPEND_S), (60), (120), (300), (600)
)
SELECT c.auto_suspend_s,
       COUNT(g.gap_s)                                        AS gaps_between_busy_periods,
       COUNT_IF(g.gap_s > c.auto_suspend_s)                  AS suspend_resume_cycles,
       SUM(LEAST(g.gap_s, c.auto_suspend_s)) / 3600          AS idle_hours,
       APPROX_PERCENTILE(g.gap_s, 0.5)                       AS median_gap_s
FROM candidates c
CROSS JOIN gaps g
GROUP BY c.auto_suspend_s
ORDER BY c.auto_suspend_s;

-- [C] Who keeps it awake? Query fingerprints by user/role, with cadence. A poller/keep-alive shows
--     many runs, a steady median interval below AUTO_SUSPEND, tiny exec time, and many hours of day.
--     Sample text comes from the last full day only (cheap); NULL = the fingerprint didn't run then.
WITH q AS (
    SELECT user_name, role_name, query_parameterized_hash, query_tag, query_type,
           start_time, execution_time
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE warehouse_name = '$WAREHOUSE_NAME'
      AND start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND warehouse_size IS NOT NULL
), g AS (
    SELECT q.*,
           DATEDIFF('second',
                    LAG(start_time) OVER (PARTITION BY user_name, query_parameterized_hash ORDER BY start_time),
                    start_time) AS secs_since_prev_run
    FROM q
), ranked AS (
    SELECT user_name, role_name, query_parameterized_hash,
           ANY_VALUE(query_tag)                     AS sample_query_tag,
           ANY_VALUE(query_type)                    AS query_type,
           COUNT(*)                                 AS runs,
           COUNT(DISTINCT TO_DATE(start_time))      AS active_days,
           COUNT(DISTINCT HOUR(start_time))         AS distinct_hours_of_day,
           MEDIAN(secs_since_prev_run) / 60         AS median_minutes_between_runs,
           SUM(execution_time) / 3.6e6              AS exec_hours,
           AVG(execution_time) / 1000               AS avg_exec_s
    FROM g
    GROUP BY user_name, role_name, query_parameterized_hash
    ORDER BY runs DESC
    LIMIT 25
), samples AS (
    SELECT query_parameterized_hash, ANY_VALUE(query_text) AS sample_text
    FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
    WHERE warehouse_name = '$WAREHOUSE_NAME'
      AND start_time >= DATEADD('day', -1, CURRENT_DATE())
      AND start_time <  CURRENT_DATE()
      AND query_parameterized_hash IN (SELECT query_parameterized_hash FROM ranked)
    GROUP BY query_parameterized_hash
)
SELECT r.user_name, r.role_name, r.query_parameterized_hash, r.sample_query_tag, r.query_type, r.runs,
       r.active_days, r.distinct_hours_of_day, r.median_minutes_between_runs, r.exec_hours, r.avg_exec_s,
       LEFT(REGEXP_REPLACE(REGEXP_REPLACE(s.sample_text, $$'[^']*'$$, $$'?'$$), $$\s+$$, ' '), 300) AS sample_query_redacted
FROM ranked r
LEFT JOIN samples s ON s.query_parameterized_hash = r.query_parameterized_hash
ORDER BY r.runs DESC;

-- [D] Optional (needs SESSIONS / SECURITY_VIEWER): which client tools send the queries.
--     Sessions can outlive the window, so sessions from 30 extra days are included;
--     NULL client = session older than that.
SELECT s.client_application_id,
       TRY_PARSE_JSON(s.client_environment):APPLICATION::STRING AS application,
       q.user_name,
       COUNT(*)                              AS queries,
       SUM(q.execution_time) / 3.6e6         AS exec_hours,
       COUNT(DISTINCT TO_DATE(q.start_time)) AS active_days
FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY q
LEFT JOIN SNOWFLAKE.ACCOUNT_USAGE.SESSIONS s
       ON s.session_id = q.session_id
      AND s.created_on >= DATEADD('day', -$QH_DAYS - 30, CURRENT_DATE())
WHERE q.warehouse_name = '$WAREHOUSE_NAME'
  AND q.start_time >= DATEADD('day', -$QH_DAYS, CURRENT_DATE())
  AND q.start_time <  CURRENT_DATE()
  AND q.warehouse_size IS NOT NULL
GROUP BY s.client_application_id, application, q.user_name
ORDER BY queries DESC
LIMIT 25;
