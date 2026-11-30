-- costsleuth test seed: creates KNOWN WASTE on a Snowflake TRIAL account so you can check that the
-- skill finds it. NEVER run this in a production account.
--
-- Cost: all test warehouses share a resource monitor capped at 30 credits. Expect ~15-20 credits
-- for an 8-hour run. Run as ACCOUNTADMIN. See README.md for the timeline and expected findings.

USE ROLE ACCOUNTADMIN;

-- Guardrail: hard cap for everything below ------------------------------------------------------
CREATE RESOURCE MONITOR IF NOT EXISTS CS_TEST_RM WITH
  CREDIT_QUOTA = 30
  FREQUENCY = MONTHLY
  START_TIMESTAMP = IMMEDIATELY
  TRIGGERS ON 100 PERCENT DO SUSPEND_IMMEDIATE;

-- Warehouses, each with a planted problem ----------------------------------------------------------
-- SF1 + SF4: BI warehouse with a 10-minute auto-suspend, polled every 5 minutes -> never sleeps.
CREATE WAREHOUSE IF NOT EXISTS CS_BI_WH
  WAREHOUSE_SIZE = XSMALL AUTO_SUSPEND = 600 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE
  RESOURCE_MONITOR = CS_TEST_RM;
-- SF2: Large warehouse that only ever runs tiny lookups.
CREATE WAREHOUSE IF NOT EXISTS CS_REPORTING_WH
  WAREHOUSE_SIZE = LARGE AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE
  RESOURCE_MONITOR = CS_TEST_RM;
-- SF6 / SF13: transformation warehouse running a "dbt" model that is fully rebuilt every hour.
CREATE WAREHOUSE IF NOT EXISTS CS_TRANSFORM_WH
  WAREHOUSE_SIZE = SMALL AUTO_SUSPEND = 60 AUTO_RESUME = TRUE INITIALLY_SUSPENDED = TRUE
  RESOURCE_MONITOR = CS_TEST_RM;

CREATE DATABASE IF NOT EXISTS CS_TEST;
CREATE SCHEMA IF NOT EXISTS CS_TEST.WASTE DATA_RETENTION_TIME_IN_DAYS = 7;
USE SCHEMA CS_TEST.WASTE;
USE WAREHOUSE CS_TRANSFORM_WH;

-- Source table: ~100M synthetic events (append-mostly, like a real event stream) -----------------
CREATE TABLE IF NOT EXISTS EVENTS AS
SELECT SEQ8()                                                                    AS event_id,
       DATEADD('second', -UNIFORM(0, 31536000, RANDOM()), CURRENT_TIMESTAMP())  AS event_ts,
       UNIFORM(1, 100000, RANDOM())                                              AS user_id,
       ARRAY_CONSTRUCT('view', 'click', 'purchase')[UNIFORM(0, 2, RANDOM())]::STRING AS event_type,
       UNIFORM(1, 50000, RANDOM()) / 100                                         AS amount
FROM TABLE(GENERATOR(ROWCOUNT => 100000000));

-- SF12: a large copy nobody will ever read.
CREATE TABLE IF NOT EXISTS EVENTS_BACKUP_2025 AS SELECT * FROM EVENTS;

-- Tasks that generate the waste -------------------------------------------------------------------
-- SF4: "BI poller": a tiny query every 5 minutes. CURRENT_TIMESTAMP() defeats the result cache, so
-- every run wakes the warehouse; with AUTO_SUSPEND = 600 it never suspends.
CREATE OR REPLACE TASK CS_BI_POLLER
  WAREHOUSE = CS_BI_WH
  SCHEDULE = '5 MINUTE'
  QUERY_TAG = 'looker-like-poller'
AS
  SELECT COUNT(*) FROM CS_TEST.WASTE.EVENTS
  WHERE event_id < 1000 AND event_ts < CURRENT_TIMESTAMP();

-- SF2: tiny lookups on a Large warehouse every 15 minutes (each resume bills 60 s at 8 credits/h).
CREATE OR REPLACE TASK CS_REPORTING_LOOKUP
  WAREHOUSE = CS_REPORTING_WH
  SCHEDULE = '15 MINUTE'
AS
  SELECT event_type, COUNT(*) FROM CS_TEST.WASTE.EVENTS
  WHERE event_id BETWEEN 1000 AND 2000 AND event_ts < CURRENT_TIMESTAMP()
  GROUP BY event_type;

-- Source growth: ~0.1% new rows per hour, so an incremental model would process very little.
CREATE OR REPLACE TASK CS_LOAD_EVENTS
  WAREHOUSE = CS_TRANSFORM_WH
  SCHEDULE = '60 MINUTE'
AS
  INSERT INTO CS_TEST.WASTE.EVENTS
  SELECT SEQ8() + 1000000000000, CURRENT_TIMESTAMP(), UNIFORM(1, 100000, RANDOM()),
         'view', UNIFORM(1, 50000, RANDOM()) / 100
  FROM TABLE(GENERATOR(ROWCOUNT => 100000));

-- SF6 + SF13 + SF12 (write-only): a dbt-style `table` model rebuilt from scratch every hour, as a
-- PERMANENT table (like dbt `transient: false`), with dbt's default query comment appended.
CREATE OR REPLACE TASK CS_DBT_FCT_EVENTS_DAILY
  WAREHOUSE = CS_TRANSFORM_WH
  SCHEDULE = '60 MINUTE'
  QUERY_TAG = 'dbt'
AS
  CREATE OR REPLACE TABLE CS_TEST.WASTE.FCT_EVENTS_DAILY AS
  SELECT TO_DATE(event_ts) AS event_date, event_type, user_id,
         COUNT(*) AS events, SUM(amount) AS amount
  FROM CS_TEST.WASTE.EVENTS
  GROUP BY 1, 2, 3
  /* {"app": "dbt", "dbt_version": "1.10.0", "profile_name": "costsleuth_test", "target_name": "prod", "node_id": "model.costsleuth_test.fct_events_daily"} */;

ALTER TASK CS_BI_POLLER RESUME;
ALTER TASK CS_REPORTING_LOOKUP RESUME;
ALTER TASK CS_LOAD_EVENTS RESUME;
ALTER TASK CS_DBT_FCT_EVENTS_DAILY RESUME;

-- After ~8 hours, stop the waste (but keep the objects until you've run the investigation):
--   ALTER TASK CS_TEST.WASTE.CS_BI_POLLER SUSPEND;
--   ALTER TASK CS_TEST.WASTE.CS_REPORTING_LOOKUP SUSPEND;
--   ALTER TASK CS_TEST.WASTE.CS_LOAD_EVENTS SUSPEND;
--   ALTER TASK CS_TEST.WASTE.CS_DBT_FCT_EVENTS_DAILY SUSPEND;
