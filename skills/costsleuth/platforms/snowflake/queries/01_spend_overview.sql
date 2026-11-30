-- costsleuth · snowflake · 01_spend_overview.sql
-- Purpose : Where does the money go? Credits by service type (current vs. previous window),
--           daily trend with spike detection, storage volume, data transfer volume.
-- Phase   : 1 (Spend overview)
-- Views   : ACCOUNT_USAGE.METERING_DAILY_HISTORY (latency up to 3 h), STORAGE_USAGE (2 h),
--           DATA_TRANSFER_HISTORY (2 h)
-- Params  : $LOOKBACK_DAYS (default 30)
-- Output  : [A] one row per service type · [B] one row per day · [C] one row · [D] <= 20 rows
-- Notes   : Window = [today - N days, today). Today is excluded (partial). credits_billed includes
--           the daily cloud-services adjustment (cloud services are billed only above 10% of daily
--           warehouse compute). Storage and data transfer are not in credits: convert with the
--           storage $/TB-month and transfer $/TB rates (PLAYBOOK §Rates).

-- [A] Credits by service type, current vs. previous window of the same length.
SELECT service_type,
       SUM(IFF(usage_date >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_billed, 0))                    AS credits_billed,
       SUM(IFF(usage_date >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_used_compute, 0))              AS credits_compute,
       SUM(IFF(usage_date >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_used_cloud_services, 0))       AS credits_cloud_services,
       SUM(IFF(usage_date >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_adjustment_cloud_services, 0)) AS credits_cs_adjustment,
       SUM(IFF(usage_date <  DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_billed, 0))                    AS prev_credits_billed,
       RATIO_TO_REPORT(SUM(IFF(usage_date >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE()), credits_billed, 0))) OVER () AS share_of_total
FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_DAILY_HISTORY
WHERE usage_date >= DATEADD('day', -2 * $LOOKBACK_DAYS, CURRENT_DATE())
  AND usage_date <  CURRENT_DATE()
GROUP BY service_type
ORDER BY credits_billed DESC;

-- [B] Daily billed credits with a trailing 7-day average; vs_trailing_avg > ~1.5 marks a spike,
--     a sustained shift marks a step change. Note the weekday pattern before calling a spike.
WITH daily AS (
    SELECT usage_date,
           SUM(credits_billed)                                               AS credits_billed,
           SUM(IFF(service_type = 'WAREHOUSE_METERING', credits_billed, 0))  AS warehouse_credits,
           SUM(IFF(service_type <> 'WAREHOUSE_METERING', credits_billed, 0)) AS other_credits
    FROM SNOWFLAKE.ACCOUNT_USAGE.METERING_DAILY_HISTORY
    WHERE usage_date >= DATEADD('day', -$LOOKBACK_DAYS - 7, CURRENT_DATE())
      AND usage_date <  CURRENT_DATE()
    GROUP BY usage_date
), trended AS (
    SELECT usage_date,
           DAYNAME(usage_date) AS day_of_week,
           credits_billed,
           warehouse_credits,
           other_credits,
           AVG(credits_billed) OVER (ORDER BY usage_date ROWS BETWEEN 7 PRECEDING AND 1 PRECEDING) AS trailing_7d_avg
    FROM daily
)
SELECT usage_date, day_of_week, credits_billed, warehouse_credits, other_credits, trailing_7d_avg,
       credits_billed / NULLIF(trailing_7d_avg, 0) AS vs_trailing_avg
FROM trended
WHERE usage_date >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
ORDER BY usage_date;

-- [C] Account storage (average daily TB over the window, plus first/last day for growth).
--     storage_bytes includes Time Travel. Billable TB ~= avg (storage + stage + failsafe + hybrid).
SELECT AVG(storage_bytes)                / POWER(1024, 4) AS avg_storage_tb,
       AVG(stage_bytes)                  / POWER(1024, 4) AS avg_stage_tb,
       AVG(failsafe_bytes)               / POWER(1024, 4) AS avg_failsafe_tb,
       AVG(hybrid_table_storage_bytes)   / POWER(1024, 4) AS avg_hybrid_tb,
       MIN_BY(storage_bytes + stage_bytes + failsafe_bytes, usage_date) / POWER(1024, 4) AS first_day_total_tb,
       MAX_BY(storage_bytes + stage_bytes + failsafe_bytes, usage_date) / POWER(1024, 4) AS last_day_total_tb
FROM SNOWFLAKE.ACCOUNT_USAGE.STORAGE_USAGE
WHERE usage_date >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
  AND usage_date <  CURRENT_DATE();

-- [D] Data transfer volume (billed per TB for cross-region / cross-cloud / internet egress).
SELECT transfer_type,
       source_cloud, source_region, target_cloud, target_region,
       SUM(bytes_transferred::FLOAT) / POWER(1024, 4) AS tb_transferred
FROM SNOWFLAKE.ACCOUNT_USAGE.DATA_TRANSFER_HISTORY
WHERE start_time >= DATEADD('day', -$LOOKBACK_DAYS, CURRENT_DATE())
  AND start_time <  CURRENT_DATE()
GROUP BY transfer_type, source_cloud, source_region, target_cloud, target_region
ORDER BY tb_transferred DESC
LIMIT 20;
