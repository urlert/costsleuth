# Snowflake waste patterns

Each pattern: **Symptoms → How to confirm → Fix → Savings formula → Watch out for**. Query references are `queries/<file>` and the part letter, e.g. `04 [B]`. Formulas build on [savings.md](../../savings.md). Credit rates are in [PLAYBOOK.md §Rates](PLAYBOOK.md#rates-and-billing-rules).

Thresholds here are **rules of thumb that tell you where to look**, not verdicts. Confirm with data before reporting.

| # | Pattern | Main evidence |
|---|---|---|
| [SF1](#sf1-auto-suspend-too-high--warehouse-idling) | Auto-suspend too high / warehouse idling | 02, 03, 04 [A][B] |
| [SF2](#sf2-oversized-warehouse) | Oversized warehouse | 05 [A][B], 06 |
| [SF3](#sf3-undersized-warehouse-remote-spill) | Undersized warehouse (remote spill) | 05 [A], 06, 07 |
| [SF4](#sf4-bi-keep-alive--polling-keeps-a-warehouse-awake) | BI keep-alive / polling keeps a warehouse awake | 04 [A][C][D] |
| [SF5](#sf5-repeated-heavy-queries-missing-the-cache) | Repeated heavy queries missing the cache | 07 [C] |
| [SF6](#sf6-dbt-full-rebuilds-that-should-be-incremental) | dbt full rebuilds that should be incremental | 08 [A][B][C] |
| [SF7](#sf7-poor-pruning--full-scans) | Poor pruning / full scans | 07 [A][B], 06, 08 |
| [SF8](#sf8-auto-clustering-costs-more-than-it-saves) | Auto-clustering costs more than it saves | 09 [A][B][C] |
| [SF9](#sf9-search-optimization-materialized-views-and-other-serverless-features) | Search optimization, MVs, other serverless features | 09 [A][B][C][F] |
| [SF10](#sf10-multi-cluster-scaling-misconfigured) | Multi-cluster scaling misconfigured | 03, 05 [B][C][D] |
| [SF11](#sf11-high-cloud-services-usage) | High cloud-services usage | 09 [D][E] |
| [SF12](#sf12-unused-large-tables-and-write-only-pipelines) | Unused large tables / write-only pipelines | 10 [B], 11 |
| [SF13](#sf13-excess-time-travel--fail-safe-on-churny-tables) | Excess Time Travel / Fail-safe on churny tables | 10 [B][C] |
| [SF14](#sf14-devtest-on-production-sized-compute) | Dev/test on production-sized compute | 02, 03, 05 |
| [SF15](#sf15-heavy-etl-better-suited-to-another-engine-advisory) | Heavy ETL better suited to another engine (advisory) | 06, 08 |
| [SF16](#sf16-failed-timed-out-and-cancelled-queries) | Failed, timed-out and cancelled queries | 12 [A][B][C] |
| [SF17](#sf17-an-automated-tool-manages-warehouse-settings) | An automated tool manages warehouse settings | 03 [D][E] |
| [SF18](#sf18-dynamic-tables-refreshing-more-than-they-are-used) | Dynamic tables refreshing more than they're used | 09 [G][C] |
| [SF19](#sf19-query-acceleration-costs-more-than-it-saves) | Query Acceleration costs more than it saves | 09 [A][H] |
| [SF20](#sf20-backfill-or-one-off-running-at-full-rate) | Backfill or one-off running at full rate | 02 [A], 04 [A][C] |

---

## SF1. Auto-suspend too high / warehouse idling

**Symptoms:** In `02`, `idle_share` above about 30% and material `idle_credits`. In `03`, `auto_suspend` above 300 s, or NULL (never suspends). `uptime_share` is high compared with the amount of work.

**How to confirm:**
- `04 [A]`: is the idle spread across many hours, nights and weekends included?
- `04 [B]` (pass the current `auto_suspend` from `03`): compare `idle_hours` at the current value with the values at 60/120/300 s. A large drop confirms it.

**Fix:**
```sql
-- Run as a role with MODIFY on the warehouse. Review first.
ALTER WAREHOUSE <wh> SET AUTO_SUSPEND = 60;
-- Rollback: ALTER WAREHOUSE <wh> SET AUTO_SUSPEND = <current value from 03>;
```
For warehouses behind interactive dashboards, 120–300 s keeps the local cache warm and can be the better trade-off. Make the simulation the basis for the choice.

**Savings formula** (per month; credits/hour by size from §Rates):
```
high = (idle_hours[current] − idle_hours[new]) × credits_per_hour × 30 / N
low  = high − (cycles[new] − cycles[current]) × 60 s / 3600 × credits_per_hour × 30 / N   # each extra resume bills up to a 60 s minimum
```
Cross-check: `high` can't exceed the warehouse's `idle_credits` from `02` (normalized).

**Watch out for:**
- The local disk cache is lost on suspend, so the first queries after a resume run slower.
- A setting below 60 s rarely helps, because each resume bills at least 60 s.
- The simulation models one cluster; multi-cluster warehouses suspend clusters individually.
- **Adaptive Warehouses** (`type = ADAPTIVE`) have no per-query attribution. `02 [A]` shows them as 100% idle, which is wrong. Use `02 [B]`; SF1 and SF2 don't apply to them.
- If an automated tool manages the warehouse (SF17), change the tool's policy, not the setting.

## SF2. Oversized warehouse

**Symptoms:** `05 [A]` shows a size of Medium or larger with a high `share_under_1s`, a small `p90_scanned_gb`, almost no spill, and a high `share_exec_time_small`. `05 [B]` shows low `avg_running` and little queueing.

**How to confirm:** Look at the heaviest queries on that warehouse (`06`, filtered by warehouse). If only a few are scan-heavy, the warehouse is sized for its rare heavy jobs, or for nothing in particular. Check for latency requirements (e.g. interactive dashboards).

**Fix:** Downsize one step at a time. Alternatively, move the few heavy jobs to their own warehouse and downsize the shared one.
```sql
ALTER WAREHOUSE <wh> SET WAREHOUSE_SIZE = <one size smaller>;
-- Rollback: ALTER WAREHOUSE <wh> SET WAREHOUSE_SIZE = <current size>;
```

**Savings formula** (one size down: r = 0.5):
```
high = 0.5 × credits_compute                                                     # nothing slows down
low  = 0.5 × (idle_credits + credits_attributed_queries × share_exec_time_small) # big queries slow ~2×, cost the same
```
Inputs come from `02` and `05 [A]`.

**Watch out for:** Memory-heavy queries start to spill (watch `share_local_spill`). Concurrency capacity halves, so watch for new queueing. Re-check after a week.

## SF3. Undersized warehouse (remote spill)

**Symptoms:** In `05 [A]`, `share_remote_spill` above 0 and material `remote_spill_gb`. `06` shows top queries with `remote_spill_gb`, and `07` shows fingerprints with `runs_with_remote_spill` on every run.

**How to confirm:** The same job spills to remote storage every run and runs much longer than similar jobs. Remote spill is often 10× slower than in-memory processing.

**Fix:** Don't upsize the shared warehouse for one job:
- Run that job on a larger warehouse (for a dbt model, set `snowflake_warehouse` in its config), or on a Snowpark-optimized warehouse if it's memory-bound.
- Better still, reduce its memory needs: filter and aggregate earlier, fix exploding joins, avoid huge sorts and window partitions.

**Savings formula:** See savings.md "Upsizing". `low = 0`. `high` assumes runtime drops in proportion to the remote spill removed (e.g. 2× size and 3× faster saves a third). Recommend timing one run before and after.

**Watch out for:** This is a performance fix first. Report it as savings only if the evidence supports it.

## SF4. BI keep-alive / polling keeps a warehouse awake

**Symptoms:** A warehouse that is awake most hours (`02` `uptime_share`), including nights and weekends (`04 [A]`), with little real work. In `04 [C]`, a fingerprint with many runs, a steady `median_minutes_between_runs` below the auto-suspend, tiny `avg_exec_s`, and `distinct_hours_of_day` near 24, usually from a BI service user. `04 [D]` (optional) names the client tool.

**How to confirm:** The poller's interval is shorter than `auto_suspend`, so the warehouse never gets to suspend. Off-hours idle in `04 [A]` lines up with the poller's activity.

**Fix (in the BI tool, not Snowflake):**
- Refresh less often, or only during business hours: extract or schedule refreshes, cache and datagroup triggers, auto-refreshing pages.
- Turn on BI-side caching.
- Point the tool at its own X-Small warehouse with a 60 s auto-suspend.

Lowering auto-suspend alone (SF1) doesn't help if the poll interval is shorter than the new value.

**Savings formula:**
```
high = idle_credits in hours where the poller is the only workload (04 [A] rows, typically nights/weekends) × 30 / N
low  = 0.5 × high
```

**Watch out for:** Dashboards or alerts that genuinely need fresh data. Agree the refresh windows with their owners.

## SF5. Repeated heavy queries missing the cache

**Symptoms:** `07 [C]`: identical `SELECT`s (same `query_hash`) that run many times, each taking more than a second on the warehouse.

**How to confirm:** The result cache reuses results only for identical text, when the underlying data is unchanged, and within 24 hours. Find the blocker:
- the source tables change between runs (any DML on them invalidates the cache);
- non-deterministic functions such as `CURRENT_TIMESTAMP()`, `RANDOM()` or `UUID_STRING()`;
- `USE_CACHED_RESULT = FALSE`.

Compare the run cadence with how often the sources actually change.

**Fix:**
- Materialize the result as a table, or a dynamic table with a suitable `TARGET_LAG`, and point the consumer at it.
- Refresh it only as often as the sources change.
- Remove the non-deterministic functions.
- Use BI-side caching.

**Savings formula:** savings.md "Repeated identical work". `necessary_runs` = how many times the sources change in the window.

**Watch out for:** Materializing adds its own refresh cost. Subtract it.

## SF6. dbt full rebuilds that should be incremental

**Symptoms:** In `08 [A]`, a model with a high `full_rebuilds` count (daily or more often), material credits (ranked by `08 [A]`, sized by `08 [B]`), and a large, slowly growing `avg_rows_written_per_run`. It is typically an event, fact or log-style table.

**How to confirm:** `08 [C]` for that model:
- each run rewrites roughly the whole table (`rows_inserted` ≈ the table's row count);
- the row count grows only a few percent per run;
- `scanned_gb` per run is roughly the size of all its sources.

`changed_fraction` = rows added per run ÷ total rows.

**Fix (dbt, for the human):**
```sql
{{ config(materialized='incremental', unique_key='<key>', incremental_strategy='merge') }}
select ... from {{ ref('<source_model>') }}
{% if is_incremental() %}
  where <updated_at> > (select max(<updated_at>) from {{ this }})
{% endif %}
```
Add a scheduled `--full-refresh` (e.g. weekly) if late or changed data needs it.

Related findings in the same query:
- **Rebuilt more often than its sources change**: lower the job frequency instead.
- **Written but never read** (`11 [A]` status `WRITE-ONLY`): disable the model (SF12).

**Savings formula:** savings.md "Full rebuild → incremental", with `changed_fraction` from `08 [C]` and overhead 1.5 (high) to 3 (low).

**Watch out for:** Late-arriving or updated rows, deletes in the source, and schema changes. A MERGE into a large target can scan the whole target (see SF7 and `incremental_predicates`).

## SF7. Poor pruning / full scans

**Symptoms:** In `07 [A]`/`[B]`, a fingerprint with a `scan_ratio` above about 0.8 on large tables (`max_partitions_total` > 1,000) and a high `scanned_tb`. Also dbt MERGEs whose `scan_ratio` is near 1 on large targets (`08`).

**How to confirm:** Read the redacted query shape. Does it filter on a column that matches how the data was loaded (e.g. an event date)? Are filter columns wrapped in functions or casts? Is the only filter on a joined dimension, which gives no pruning on the fact table?

**Fix:**
- Add or rewrite filters on a column that correlates with load order (date ranges). Keep filter columns unwrapped.
- For dbt MERGEs, add `incremental_predicates` (e.g. `DBT_INTERNAL_DEST.<date_col> >= dateadd(day, -3, current_date)`).
- Only then consider a clustering key (check SF8 first), or search optimization for selective point lookups (SF9).

**Savings formula:**
```
high = fingerprint_credits × (1 − expected_scan_ratio / current_scan_ratio)
low  = 0.5 × high
```
Confidence is Low until a rewrite has been tested.

**Watch out for:** Clustering to fix pruning has its own ongoing cost. Model it under SF8.

## SF8. Auto-clustering costs more than it saves

**Symptoms:** Material `AUTO_CLUSTERING` credits in `09 [A]`. In `09 [B]`, `times_reclustered` well above about 4 per month, which means the table is churning (constant rewrites, or a too-fine key such as a raw timestamp).

**How to confirm:** `09 [C]` (pass the uppercase names from `[B]`): few reads, or few distinct readers, compared with the clustering spend. Check whether the queries that read the table filter on the clustering key at all.

**Fix:**
```sql
ALTER TABLE <t> SUSPEND RECLUSTER;          -- pause; Rollback: ALTER TABLE <t> RESUME RECLUSTER;
-- or remove / coarsen the key:
ALTER TABLE <t> DROP CLUSTERING KEY;        -- Rollback: ALTER TABLE <t> CLUSTER BY (<current key from 09 [B]>);
ALTER TABLE <t> CLUSTER BY (TO_DATE(<ts>)); -- coarser key: less reclustering
```
For dbt models with `cluster_by`, the table is rebuilt (and sorted) on every run. Paying for automatic clustering on top of that is usually wasted. Review the model's clustering configs.

**Savings formula:** savings.md "Serverless or background feature removed" (`high` = clustering credits; `low` = half unless the read cost impact is known).

**Watch out for:** Queries that depend on pruning slow down. Compare `scan_ratio` for the table's readers before and after.

## SF9. Search optimization, materialized views and other serverless features

**Symptoms:** In `09 [A]`/`[B]`, material credits for `SEARCH_OPTIMIZATION`, `MATERIALIZED_VIEW`, `SERVERLESS_TASK`, `PIPE`, `QUERY_ACCELERATION`, `REPLICATION`, AI services or similar. `09 [C]` shows few reads of the objects being maintained.

**How to confirm:**
- **Search optimization:** are the readers actually doing selective point lookups?
- **Materialized views:** a base table that changes constantly makes refreshes expensive.
- **Serverless tasks:** the schedule may be far more frequent than the data changes.
- **Snowpipe:** in `09 [F]`, a small `avg_file_mb` (well under ~100 MB) with a high `credits_per_gb` points to small-file overhead.

**Fix (examples):**
```sql
ALTER TABLE <t> DROP SEARCH OPTIMIZATION;   -- Rollback: ALTER TABLE <t> ADD SEARCH OPTIMIZATION; (rebuild cost!)
ALTER MATERIALIZED VIEW <mv> SUSPEND;        -- Rollback: ALTER MATERIALIZED VIEW <mv> RESUME;
ALTER TASK <task> SET SCHEDULE = '<less frequent>';  -- Rollback: the current schedule
```
For Snowpipe, batch files upstream to roughly 100–250 MB compressed.

**Savings formula:** savings.md "Serverless or background feature removed". For less frequent schedules, use "Lower frequency".

**Watch out for:** Re-adding search optimization or MVs means paying to rebuild them. Run a trial (suspend first) where possible.

## SF10. Multi-cluster scaling misconfigured

**Symptoms:**
- In `03`, `min_cluster_count` > 1. That is maximized mode: every cluster runs whenever the warehouse runs.
- Or a high `max_cluster_count` with the `STANDARD` scaling policy on a workload that tolerates queueing.
- In `05 [C]`, clusters 2+ do little work. In `05 [B]`, little queueing.

**How to confirm:** `05 [D]` shows frequent cluster spin-ups. The extra clusters' work (`05 [C]`) is small compared with what they cost.

**Fix:**
```sql
ALTER WAREHOUSE <wh> SET MIN_CLUSTER_COUNT = 1 SCALING_POLICY = 'ECONOMY';
-- Rollback: ALTER WAREHOUSE <wh> SET MIN_CLUSTER_COUNT = <n> SCALING_POLICY = '<current>';
```

**Savings formula:**
```
min > 1:  high = credits_compute × (min − 1) / min ;  low = 0.5 × high
policy:   low = 0, high = credits spent on clusters 2+ (estimate from 05 [C] share of exec_hours)
```

**Watch out for:** Queueing at peaks. Keep `MAX_CLUSTER_COUNT` above 1 so the warehouse can still scale out.

## SF11. High cloud-services usage

**Symptoms:** In `09 [D]`, `days_with_billed_cs` above 0 and a `cs_ratio` above 0.1. Cloud services are free up to 10% of daily warehouse compute.

**How to confirm:** `09 [E]` shows which query types and users drive it. Typical causes:
- very large volumes of tiny queries;
- metadata or `SHOW` polling by tools;
- heavy compilation (huge generated SQL);
- frequent DDL or cloning;
- `COPY` commands listing large stages.

**Fix:** Depends on the source. Reduce the polling or tiny-query volume, batch loads, switch to Snowpipe, simplify generated SQL.

**Savings formula:** `cloud_services_billed` × the share attributable to the fixable source.

**Watch out for:** Fixing SF4 often fixes this too. Don't double count.

## SF12. Unused large tables and write-only pipelines

**Symptoms:** `10 [B]` shows large tables. `11 [A]` marks them `UNUSED` (no reads or writes) or `WRITE-ONLY` (written but never read). `11 [B]` is a lower-confidence version for Standard Edition.

**How to confirm:**
- Confirm with the owners (`table_owner`).
- Reads by data-share consumers or external tools that unload data may not appear in your account's access history. Ask.
- A yearly report, a restore plan or a legal hold can make a table unread for months and still needed.

**Fix:**
```sql
-- Soft-delete first; drop after an agreed waiting period.
ALTER TABLE <t> RENAME TO <t>_deprecated_<yyyymmdd>;   -- Rollback: rename back
DROP TABLE <t>_deprecated_<yyyymmdd>;                   -- recoverable with UNDROP during Time Travel retention
```
For `WRITE-ONLY` tables, stop the pipeline that produces them (e.g. a dbt model with `enabled: false`). That saves its compute (from `08`) as well as storage.

**Savings formula:** savings.md "Storage removed". Dropped permanent tables keep billing for Time Travel retention plus 7 days of Fail-safe. Add the producer's compute for write-only pipelines.

**Watch out for:** Never recommend dropping without the soft-delete step and owner confirmation.

## SF13. Excess Time Travel / Fail-safe on churny tables

**Symptoms:** In `10 [B]`/`[C]`:
- a high `churn_ratio` (Time Travel + Fail-safe bytes > active bytes);
- many `dropped_versions` of one table name in `[C]` (rebuilt with `CREATE OR REPLACE`, so each old copy keeps billing);
- non-transient staging or intermediate tables rebuilt every run;
- `time_travel_days` set high (e.g. 30–90) on data that can be rebuilt.

**How to confirm:** Can the table be rebuilt from its sources (staging, intermediate, dbt-built)? Then Fail-safe and long Time Travel buy you nothing. dbt-snowflake creates tables as **transient by default**, so a permanent dbt table means someone set `transient: false`.

**Fix:**
```sql
ALTER TABLE <t> SET DATA_RETENTION_TIME_IN_DAYS = 1;   -- Rollback: = <current time_travel_days>
```
For rebuildable data, recreate it as transient: `CREATE TRANSIENT TABLE ...`, or for dbt remove `transient: false`. Transient tables have no Fail-safe and at most 1 day of Time Travel.

**Savings formula:**
```
monthly = (failsafe_tb + time_travel_tb × (1 − new_days / current_days)) × $ per TB-month
```
Changes take effect as the old data ages out (Fail-safe: 7 days).

**Watch out for:** You give up recovery for those tables. Apply this only to data you can rebuild.

## SF14. Dev/test on production-sized compute

**Symptoms:** Warehouses named like `DEV`, `TEST`, `QA`, `SANDBOX`, `CI` or `STAGING` (`02`, `03`) that are Medium or larger, have material spend, run off-hours, have a long auto-suspend, or have no resource monitor.

**How to confirm:** Who uses them (`04 [C]`) and the workload shape (`05 [A]`). Dev workloads rarely need more than X-Small or Small.

**Fix:**
- Downsize (SF2) and set auto-suspend to 60 s (SF1).
- Add a resource monitor with a monthly quota.
- Point dev targets (dbt `dev` profiles) at an X-Small warehouse.
- Make CI incremental: build only changed models, with deferral to production.

**Savings formula:** Combine SF1 and SF2 for these warehouses, overlap-adjusted.

**Watch out for:** The reverse case: a warehouse *named* dev/test that runs production work. Check `04 [C]` for scheduled service users (dbt, orchestrators, BI) with steady cadences. If they're there, don't downsize it. Report it as a naming/ownership issue: move the production jobs to a production warehouse, then right-size both.

## SF15. Heavy ETL better suited to another engine (advisory)

**Symptoms:** A few very large transformation workloads (`06`, `08`) dominate spend on Large+ warehouses, e.g. raw JSON parsing, large reprocessing or feature engineering.

**How to confirm:** They are already optimized (SF3, SF6 and SF7 don't apply), and they run often.

**Fix:**
- First, the right Snowflake option: Gen2 warehouses (Snowflake positions them for DML-heavy work), Snowpark-optimized warehouses for memory-bound jobs, or incremental processing.
- Then, as a strategic option, open table formats (Iceberg) with a cheaper engine for the heavy step.

**Savings formula:** Don't put a number in the headline total. Give the current cost as the ceiling, and list migration effort, egress and operational costs. Confidence: Low.

**Watch out for:** Re-platforming is rarely the first fix. Present it last.

## SF16. Failed, timed-out and cancelled queries

**Symptoms:** `12 [A]` shows material `est_credits` (or attributed credits in `12 [C]`) in the `timeout`, `canceled` or `error` classes. In `12 [B]`, fingerprints fail again and again with a high `failure_rate`, often after running a long time (`avg_exec_s_before_failing`).

**How to confirm:**
- The same fingerprint fails on a schedule. A daily job that runs 55 minutes and then hits a 1-hour timeout is pure waste.
- Retry loops: many failures in a short time from one user.
- BI queries cancelled by users or by tool-side timeouts after scanning a lot.

Check whether the failures are recent (`last_start`), and whether a later run succeeds (`all_runs` vs. `failures`).

**Fix:**
- **Fail fast.** Set a statement timeout close to the job's normal runtime, so a stuck run costs minutes instead of hours:
  ```sql
  ALTER WAREHOUSE <wh> SET STATEMENT_TIMEOUT_IN_SECONDS = <value>;  -- or ALTER USER <svc_user> SET ...
  -- Rollback: ALTER WAREHOUSE <wh> SET STATEMENT_TIMEOUT_IN_SECONDS = <current>;
  ```
- **Fix the cause:** the query, its data volume, or a lock or dependency.
- **Stop retrying deterministic errors:** cap retries in the orchestrator or BI tool.
- **Disable jobs whose output no longer exists or isn't used.**

**Savings formula:**
```
avoidable = credits of failed runs of recurring failing fingerprints (12 [B]/[C])
high = 0.9 × avoidable            # the failure is fixed or the job is removed
low  = time saved by failing fast = failures × (avg_exec_s_before_failing − new_timeout_s) / 3600 × credits/hour
```
If no fix is known yet, report `low` only, at Medium confidence.

**Watch out for:**
- A lower timeout also kills legitimate long runs. Base it on the successful runs' durations, not on the failures'.
- Cancellations by humans in ad-hoc tools are normal. Focus on recurring, automated failures.

## SF17. An automated tool manages warehouse settings

**Symptoms:** In `03 [D]`, one service user or role (a third-party cost optimizer, Terraform or another IaC pipeline, a scheduler) accounts for most `ALTER_WAREHOUSE`, `RESIZE_WAREHOUSE` or `SUSPEND_WAREHOUSE`/`RESUME_WAREHOUSE` events, often around the clock.

**How to confirm:**
- Name the user or tool, its warehouses, and how often it changes them (`events`, `first_event`/`last_event`).
- Ask the user (it's also a preflight question) whether they run such a tool, or manage warehouses with IaC.

**Fix:** Don't recommend changing settings the tool will override, or that Terraform will revert on its next apply. Recommend changing the tool's policy or the IaC code instead, and name the setting and value.

If the tool itself burns credits (constant resizes, or resumes just to probe), report that as its own finding, with the events as evidence.

**Savings formula:** The same formulas as the underlying pattern (SF1, SF2, SF10), applied through the tool. Confidence drops one level if the tool's behavior isn't documented.

**Watch out for:** Two tools fighting each other, e.g. an optimizer resizing while Terraform resets the size. That shows up as alternating events from two users.

## SF18. Dynamic tables refreshing more than they're used

**Symptoms:** In `09 [G]`:
- high `attributed_credits` or `refresh_hours` for a dynamic table;
- mostly `full_refreshes` where incremental refresh was expected;
- a `target_lag_sec` far shorter than anyone needs the data (e.g. 1 minute for a dashboard viewed daily);
- many `failed_refreshes`.

**How to confirm:** `09 [C]` with the dynamic tables' qualified names shows how often they're actually read, and by whom. Full refreshes usually come from query constructs that block incremental refresh; check the definition in Snowsight.

**Fix:**
```sql
ALTER DYNAMIC TABLE <dt> SET TARGET_LAG = '<longer lag, e.g. 1 hour>';   -- Rollback: SET TARGET_LAG = '<current>'
ALTER DYNAMIC TABLE <dt> SUSPEND;                                        -- unused: Rollback: ALTER DYNAMIC TABLE <dt> RESUME;
```
Also: rewrite the query so it can refresh incrementally, and run it on an appropriately sized warehouse.

**Savings formula:** "Lower frequency" in savings.md: cost per refresh × (current refreshes − refreshes at the new lag). For unused dynamic tables, the whole refresh cost (Medium confidence).

**Watch out for:** Downstream dynamic tables. A longer lag upstream delays everything downstream; check `09 [G]` for the chain before changing it.

## SF19. Query Acceleration costs more than it saves

**Symptoms:** In `09 [A]`, `QUERY_ACCELERATION` credits are material for a warehouse. `09 [H]` shows them coming from few `accelerated_fingerprints`, or from scheduled jobs rather than interactive queries.

**How to confirm:** Compare `qas_credits` with the accelerated queries' `accelerated_exec_hours` × the warehouse's credits/hour. If the service costs about as much as the warehouse time it's accelerating, it isn't paying off. A high `median_upper_limit_scale_factor` with small gains suggests the max scale factor is set too high.

**Fix:**
```sql
ALTER WAREHOUSE <wh> SET QUERY_ACCELERATION_MAX_SCALE_FACTOR = <lower, e.g. 2>;  -- Rollback: = <current>
ALTER WAREHOUSE <wh> SET ENABLE_QUERY_ACCELERATION = FALSE;                     -- Rollback: = TRUE
```
For a few heavy scheduled jobs, a separate, right-sized warehouse is often cheaper than acceleration.

**Savings formula:** savings.md "Serverless or background feature removed". `low` subtracts the extra warehouse time the accelerated queries would need without the service; estimate it as their `accelerated_exec_hours` × credits/hour × 0.5 unless you know better.

**Watch out for:** Interactive dashboards with latency targets. Agree on acceptable runtimes first.

## SF20. Backfill or one-off running at full rate

**Symptoms:** In `02 [A]`, a warehouse whose `first_hour_seen` falls inside the window (or with a big jump vs. `prev_credits_compute`) runs most hours at a high rate. `04 [C]` shows one job or user doing the work. Typical causes are a migration, a backfill, a reprocessing job, or a load test someone forgot.

**How to confirm:** Check `03 [E]` for who created or resized the warehouse, and when. Ask the user (it's a preflight question) about backfills or migrations in flight.

**Fix:** This is usually not a configuration fix. Recommend:
- confirm the end date with the owner, and put it in the report;
- add a resource monitor with a quota that covers the planned work;
- suspend and resize the warehouse back once the work is done.

**Savings formula:** Don't count it as ongoing savings. Report the run-rate ("$X/day until it ends"), and the savings only if the work is finished but the compute keeps running.

**Watch out for:** Mistaking legitimate growth for a one-off. Ask before calling it temporary.
