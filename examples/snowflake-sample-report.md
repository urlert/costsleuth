> **Illustrative example.** The account, names and numbers are synthetic, made up to show the report format and the level of evidence costsleuth aims for. They don't come from a real customer.

# Snowflake cost investigation: acme-analytics

**Period:** 2026-10-31 – 2026-11-29 (30 days) · **Generated:** 2026-11-30 · **Rate:** $2.60 per credit (provided); storage $23/TB-month (assumed) · **Data latency:** usage data lags by up to 8 hours; today is excluded

## 1. Executive summary

Acme spent **$19,700** on Snowflake in the last 30 days, **17% more** than the 30 days before. Almost all of the increase comes from one change: `TRANSFORM_WH` was resized from Medium to Large on Nov 3 (+1,010 credits, +$2,630). The nightly dbt build only got 21% faster for double the hourly rate. The biggest ongoing waste is `BI_WH`. It's awake 94% of all hours but idle 65% of the time, kept up by a 10-minute auto-suspend and Looker's 5-minute maintenance checks. We estimate **$6,200–$9,000/month** in savings (32–46% of spend). Most of it comes from four low-risk configuration changes.

**Top actions**
1. Set `BI_WH` auto-suspend to 60 s: **$1,700–$2,300/month**, low effort
2. Return `TRANSFORM_WH` to Medium after fixing `fct_page_views`: **$1,300–$2,000/month**, low effort (check the build SLA)
3. Make `fct_page_views` incremental: **$1,300–$1,600/month**, medium effort

## 2. Spend breakdown

| Category | Spend (30 days) | Share | vs. previous 30 days |
|---|---|---|---|
| Compute: warehouses | $16,952 (6,520 credits) | 86.1% | +$2,730 (+19%) |
| Serverless features | $1,469 (565 credits) | 7.5% | +$26 (+2%) |
| Cloud services (billed) | $403 (155 credits) | 2.0% | flat |
| Storage | $874 (38.0 TB avg) | 4.4% | +$34 (+4%) |
| **Total** | **$19,698** | 100% | **+$2,790 (+17%)** |

| Warehouse | Size | Credits | Cost | Share of compute | Idle | Note |
|---|---|---|---|---|---|---|
| `TRANSFORM_WH` | Large (Medium until Nov 3) | 2,240 | $5,824 | 34% | 18% | +1,010 credits after the resize |
| `BI_WH` | Medium | 1,980 | $5,148 | 30% | 65% | Awake 94% of hours |
| `LOADING_WH` | Small | 1,400 | $3,640 | 21% | 12% | Healthy |
| `ADHOC_WH` | Small | 520 | $1,352 | 8% | 31% | — |
| `DEV_WH` | Medium | 380 | $988 | 6% | 72% | Auto-suspend 900 s |

**Trend:** daily credits were flat at about 205/day until Nov 3, then stepped up to about 245/day. No single-day spikes; weekends run about 30% lower.

## 3. Findings

### F1. `BI_WH` idles for 322 hours a month on a 10-minute auto-suspend

- **What:** `BI_WH` (Medium, 4 credits/hour) bills 1,980 credits, of which 1,290 (65%) are idle time. Its auto-suspend is 600 s, so after each query burst it stays up for 10 minutes.
- **Evidence:** `02`: idle 1,290 credits, running 677 of 720 hours. `03`: `auto_suspend = 600`. `04 [B]` simulation on actual query gaps:

  | Auto-suspend | Idle hours | Suspend/resume cycles |
  |---|---|---|
  | 600 s (current) | 322 | 1,310 |
  | 300 s | 214 | 2,240 |
  | 120 s | 139 | 3,870 |
  | **60 s** | **101** | **4,890** |
- **Why it costs money:** A warehouse bills every second it's running, whether or not queries are executing.
- **Recommended fix:**
  ```sql
  -- Run as a role with MODIFY on BI_WH. Review first.
  ALTER WAREHOUSE BI_WH SET AUTO_SUSPEND = 60;
  -- Rollback: ALTER WAREHOUSE BI_WH SET AUTO_SUSPEND = 600;
  ```
- **Estimated savings:** **$1,700–$2,300/month** · High confidence. High = (322 − 101) h × 4 credits/h = 884 credits. Low = 884 − (3,580 extra resumes × 60 s × 4 credits/h ≈ 239) = 645 credits. × $2.60.
- **Risk / effort:** Low / low. The first dashboard query after an idle minute may be slightly slower (cold cache).
- **Overlaps with:** F6, which is estimated after this fix.

### F2. `TRANSFORM_WH` was doubled in size for a 21% speed-up

- **What:** On Nov 3 `TRANSFORM_WH` was resized from Medium to Large (8 credits/hour). The nightly dbt build went from 52 to 41 minutes (0.79×) while the hourly rate doubled.
- **Evidence:** `03 [D]`: `ALTER WAREHOUSE TRANSFORM_WH SET WAREHOUSE_SIZE = 'LARGE'` (role `SYSADMIN`, 2026-11-03 09:14). `02`: 2,240 credits vs. 1,230 in the previous window. `05 [A]`: p90 exec 48 s, no remote spill, 0.3% local spill, < 1% queued. The work isn't scan-bound enough to benefit from a larger warehouse.
- **Why it costs money:** Each size up doubles credits per hour. It only pays off if runtime halves.
- **Recommended fix** (after F3, which removes the hourly full rebuild):
  ```sql
  ALTER WAREHOUSE TRANSFORM_WH SET WAREHOUSE_SIZE = MEDIUM;
  -- Rollback: ALTER WAREHOUSE TRANSFORM_WH SET WAREHOUSE_SIZE = LARGE;
  ```
- **Estimated savings:** **$1,300–$2,000/month** · Medium confidence. Baseline after F3 (midpoint): 2,240 − 545 = 1,695 credits. Cost at Medium = 1,695 × 0.5 ÷ runtime ratio. The measured ratio is 0.79, and we used 0.70–0.90 for the range: 484–753 credits saved.
- **Risk / effort:** Low effort. Medium risk: the nightly build returns to about 52 minutes. Confirm it still finishes before the 07:00 dashboard refresh.
- **Overlaps with:** F3 (estimated on the post-F3 baseline).

### F3. `fct_page_views` is rebuilt from scratch every hour while only 0.006% of it changes

- **What:** The dbt model `model.analytics.fct_page_views` is a `table` model. It's rebuilt 24 times a day (720 full rebuilds, 0 incremental runs). Each run rewrites 1.92 billion rows to add about 108,000 new ones.
- **Evidence:** `08 [A]`: 720 `CREATE_TABLE_AS_SELECT` runs, 410 GB scanned per run. `08 [B]`: 610 attributed credits (33% of `TRANSFORM_WH`'s query credits). `08 [C]`: rows written grew from 1.90B to 1.92B over 30 days.
- **Why it costs money:** Every run pays to recompute two years of history to add one hour of data.
- **Recommended fix** (dbt, for the model owner):
  ```sql
  {{ config(materialized='incremental', unique_key='page_view_id', incremental_strategy='merge',
            incremental_predicates=["DBT_INTERNAL_DEST.viewed_at >= dateadd(day, -3, current_date)"]) }}
  select ... from {{ ref('stg_page_views') }}
  {% if is_incremental() %}
    where loaded_at > (select max(loaded_at) from {{ this }})
  {% endif %}
  ```
  Schedule a weekly `--full-refresh`. Rollback: revert the commit.
- **Estimated savings:** **$1,300–$1,600/month** · Medium confidence. 0.85 credits per full run. Low: per-run cost floored at 20% of a full run (MERGE overhead) + 4 weekly full refreshes = 126 credits, so 484 credits saved. High: changed fraction 0.00006 × 1.5, so 606 credits saved.
- **Risk / effort:** Medium / medium. Late-arriving page views older than 3 days would be missed until the weekly full refresh.

### F4. `DEV_WH` is a Medium warehouse that idles 72% of the time

- **What:** A development warehouse on Medium with a 900 s auto-suspend. Most of its work is small queries (`share_exec_time_small` 0.85).
- **Evidence:** `02`: 380 credits, 274 idle. `03`: `auto_suspend = 900`. `04 [B]`: 68.5 idle hours at 900 s vs. 17.5 at 60 s (+450 cycles). `05 [A]`: p90 exec 6 s.
- **Recommended fix:**
  ```sql
  ALTER WAREHOUSE DEV_WH SET WAREHOUSE_SIZE = SMALL AUTO_SUSPEND = 60;
  -- Rollback: ALTER WAREHOUSE DEV_WH SET WAREHOUSE_SIZE = MEDIUM AUTO_SUSPEND = 900;
  ```
- **Estimated savings:** **$660–$760/month** · High confidence. Auto-suspend: 174–204 credits. Then downsizing on the remaining baseline: 80–88 credits. Total 254–292 credits.
- **Risk / effort:** Low / low.

### F5. Auto-clustering rewrites `RAW.EVENTS.EVENTS_RAW` 9 times a month on a key nobody filters by

- **What:** `EVENTS_RAW` (2.1 TB) is clustered on `event_ts`, a raw timestamp. Continuous Snowpipe inserts keep it churning, so the background service reclustered 19.3 TB in 30 days.
- **Evidence:** `09 [A]`/`[B]`: 410 credits, `times_reclustered` 9.2. `09 [C]`: 744 reads, all from `DBT_SVC`. `07 [A]`: those queries filter on `loaded_at`, not `event_ts`.
- **Recommended fix:**
  ```sql
  ALTER TABLE RAW.EVENTS.EVENTS_RAW SUSPEND RECLUSTER;
  -- Rollback: ALTER TABLE RAW.EVENTS.EVENTS_RAW RESUME RECLUSTER;
  ```
  Watch `scan_ratio` for the `DBT_SVC` fingerprints (`07`) for two weeks, then drop the key for good.
- **Estimated savings:** **$530–$1,100/month** · Medium confidence. High = all 410 credits. Low = half, allowing for reads that may lose pruning.
- **Risk / effort:** Low / low.

### F6. Looker's maintenance checks wake `BI_WH` every 5 minutes, all night and all weekend

- **What:** The Looker connection runs its PDT/datagroup trigger checks every 5 minutes, 24/7. After F1, each off-hours check resumes `BI_WH` for about 61 billed seconds.
- **Evidence:** `04 [C]`: user `LOOKER_SVC`, one fingerprint with 8,640 runs, a median 5.0 minutes apart, 0.4 s average, spread over all 24 hours. `04 [A]`: idle concentrated 19:00–07:00 and on weekends.
- **Recommended fix** (in Looker, admin): change the connection's *PDT and Datagroup Maintenance Schedule* from `*/5 * * * *` to business hours, e.g. `*/15 7-19 * * 1-5`. Rollback: restore the old cron.
- **Estimated savings:** **$480–$970/month** · Medium confidence, estimated *after* F1. 5,472 off-hours checks × 61 s × 4 credits/h = 371 credits (high). Low = half.
- **Risk / effort:** Low / low. PDTs that must refresh overnight need their own trigger.
- **Overlaps with:** F1.

### F7. Permanent staging tables pay for 30 days of Time Travel plus Fail-safe on every rebuild

- **What:** 23 dbt staging tables in `ANALYTICS.STAGING` are rebuilt daily as **permanent** tables (`transient: false` in `dbt_project.yml`) under a database-level 30-day retention.
- **Evidence:** `10 [C]`: 690 dropped versions; live active 0.9 TB, but Time Travel 6.8 TB and Fail-safe 1.4 TB.
- **Recommended fix:** remove `+transient: false` for the staging folder (dbt-snowflake's default is transient), or set `DATA_RETENTION_TIME_IN_DAYS = 1` on the schema. Rollback: restore the config.
- **Estimated savings:** **$180/month** · High confidence. (1.4 + 6.8 × 29/30) TB × $23. Starts once the old copies age out (~37 days).
- **Risk / effort:** Low / low. Staging tables can always be rebuilt from raw data.

### F8. Six tables (4.1 TB) haven't been read in 90 days

- **What:** Six large tables with no reads in `ACCESS_HISTORY` for 90 days. The largest is `ANALYTICS.BACKUP.ORDERS_2024_Q3` (1.6 TB).
- **Evidence:** `11 [A]`: all six with status `UNUSED`.
- **Recommended fix:** confirm with the owners first. Then rename to `<name>_deprecated_20261201` and drop after 30 days. Dropped tables stay recoverable with `UNDROP` during their retention period.
- **Estimated savings:** **$94/month** · Low confidence until the owners confirm.
- **Risk / effort:** Low / low, after confirmation.

**Total estimated savings:** **$6,200–$9,000/month** (32–46% of spend), overlap-adjusted. F6 is estimated after F1 and F2 after F3. The other findings are independent.

## 4. Things that looked fine

- `LOADING_WH`: Small, 12% idle, 60 s auto-suspend. Sized well.
- Remote spill: no queries. Local spill: 0.4% of queries. Queueing: under 1% of queries on every warehouse.
- Snowpipe: 60 credits, average file 140 MB (efficient). Serverless tasks: 95 credits, with schedules matching their sources.
- Cloud services: 155 billed credits (2% of spend) on 6 days, mostly from Looker's metadata polling. Recheck after F6.
- Data transfer: negligible (< 0.1 TB).

## 5. Caveats and data gaps

- Rate provided by the user. Storage rate assumed at $23/TB-month.
- Data runs through Nov 29. Per-query attribution excludes idle time and queries under ~100 ms, so F1 and F6 rely on warehouse metering and the gap simulation instead.
- F2 depends on the nightly build's deadline. F3 assumes no updates older than 3 days.
- F8 needs owner confirmation. Reads by data-share consumers aren't visible in this account.
- Human user names are omitted; only service users are shown.

## Appendix: method

- **Queries:**
  - `00` [A–F], `01` [A–C], `02`, `03` [A][D]
  - `04` [A–D] (BI_WH, DEV_WH), `05` [A–D], `06` [A][B], `07` [A][C]
  - `08` [A–C], `09` [A–D], `10` [A–C], `11` [A]

  34 statements in total.
- **Tooling:** Snowflake CLI, role `COSTSLEUTH_RO`, user `COSTSLEUTH_SVC`.
- **Investigation cost:** about 19 minutes of runtime on `COSTSLEUTH_WH` (X-Small), roughly 0.35 credits (about $0.90).
