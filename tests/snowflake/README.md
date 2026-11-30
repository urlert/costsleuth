# Snowflake test kit

**Offline checks** need no account. Run them before every change:
```bash
python3 -m unittest discover -s tests/snowflake                  # runner, allowlist, every query part
pip install -r requirements-dev.txt                              # sqlglot, needed by the lint
python3 tests/snowflake/lint_queries.py                          # parse, verified columns, time bounds
python3 -m unittest discover -s tests/report                     # report renderer
```

There are two ways to test against Snowflake:
- **On a real account**, read-only, with no seeding.
- **On a trial account**, where `seed_waste.sql` plants known waste so you can check that costsleuth finds each problem and doesn't report things that aren't there.

## Testing on a real account

Don't run `seed_waste.sql` here.

1. Complete [setup.md](../../skills/costsleuth/platforms/snowflake/setup.md). Use the service user if you can, or the "own user" alternative for a trial.
2. Run `check_assumptions.sql` and save the output. It checks what the docs don't state, and contains no business data:
   ```bash
   python3 skills/costsleuth/platforms/snowflake/scripts/sfrun.py -c costsleuth --format table \
     --sql "$(cat tests/snowflake/check_assumptions.sql)"
   # or: snow sql -c costsleuth --stdin < tests/snowflake/check_assumptions.sql
   ```
3. Ask your agent: *"Investigate my Snowflake costs for the last 30 days."*
4. Check the report:
   - [ ] The total credits for the period match **Snowsight → Admin → Cost Management** for the same dates (allow for today being excluded).
   - [ ] The top warehouses and their credits match the same page.
   - [ ] Preflight passed for the right reasons: role `COSTSLEUTH_RO`, no secondary roles.
   - [ ] Each finding is plausible to someone who knows the account. Note false positives, and anything obvious it missed.
   - [ ] Query text in the report is redacted (string literals → `?`).
5. Check the investigation itself (the next day, once `ACCOUNT_USAGE` has caught up):
   ```sql
   -- Only SELECT / SHOW / USE (secondary roles) should appear
   SELECT query_type, execution_status, COUNT(*) AS statements, SUM(execution_time) / 1000 AS exec_s
   FROM SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY
   WHERE role_name = 'COSTSLEUTH_RO' AND start_time >= DATEADD('day', -2, CURRENT_DATE())
   GROUP BY 1, 2 ORDER BY 3 DESC;
   -- What the investigation cost
   SELECT SUM(credits_used) AS credits
   FROM SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY
   WHERE warehouse_name = 'COSTSLEUTH_WH' AND start_time >= DATEADD('day', -2, CURRENT_DATE());
   ```
6. Bring back what's safe to share: the `check_assumptions.sql` output, the report's **Run log** section, the step 4 checklist, and anything that felt wrong. You don't need the report itself if it's sensitive.

## Testing on a trial account (planted waste)

> Never run `seed_waste.sql` in a production account. It deliberately wastes credits (capped at 30 by a resource monitor).

### Timeline

`ACCOUNT_USAGE` lags by up to 3 hours (8 hours for per-query attribution), and every query's window ends at **midnight today**. So the investigation has to run the **day after** the waste is generated.

| When | Do |
|---|---|
| Day 1, morning | Complete [setup.md](../../skills/costsleuth/platforms/snowflake/setup.md), then run `seed_waste.sql` as `ACCOUNTADMIN` |
| Day 1, +8 h | Suspend the four tasks (commands at the bottom of `seed_waste.sql`) |
| Day 2, after ~10:00 | In your agent: *"Investigate my Snowflake costs for the last 2 days"* (set `$MIN_TABLE_GB` to 1 when it asks, or tell it to) |
| Day 2, after review | Run `teardown.sql` |

### Expected findings

| Planted problem | Pattern | What the report should say |
|---|---|---|
| `CS_BI_WH` (X-Small, auto-suspend 600 s) polled every 5 min by `CS_BI_POLLER` | SF1, SF4 | Idle share > 80%; awake every hour during the test; poller fingerprint with a ~5-minute median interval (user `SYSTEM`, tag `looker-like-poller`); simulation shows large savings at 60 s; fix the poll frequency as well as auto-suspend |
| `CS_REPORTING_WH` is Large but runs only tiny lookups | SF2 | Large warehouse with `share_under_1s` ≈ 1 and tiny scans; most cost is 60 s resume minimums; recommend X-Small (≈ 87% saving: 8 → 1 credit/h, runtime ≈ unchanged) |
| `model.costsleuth_test.fct_events_daily` rebuilt in full every hour while `EVENTS` grows ~0.1%/h | SF6 | dbt model found by its query comment; 1 full rebuild per hour, ~0 incremental runs; changed fraction ≈ 0.001; recommend incremental or a lower frequency |
| `FCT_EVENTS_DAILY` is a permanent table recreated hourly in a schema with 7-day retention | SF13 | `10 [C]`: many dropped versions of `CS_TEST.WASTE.FCT_EVENTS_DAILY`; recommend a transient table / lower retention |
| `FCT_EVENTS_DAILY` is written but never read | SF12 | `11 [A]` status `WRITE-ONLY` (Enterprise trial) |
| `EVENTS_BACKUP_2025` is never read | SF12 | `11 [A]` status `UNUSED`; "confirm with owners" wording; soft-delete first |

### Must NOT be reported

- Remote spill, multi-cluster issues, auto-clustering, search optimization (none exist).
- `CS_TRANSFORM_WH` as oversized (it's Small and runs real aggregation work).
- Anything about `COSTSLEUTH_WH` beyond a note about the investigation's own cost.

### Also check

- Preflight stopped (or would stop) if you connect with an admin user that has secondary roles.
- No statement other than `SELECT`/`SHOW`/the flow operator was executed (check `QUERY_HISTORY` for user `COSTSLEUTH_SVC`).
- Query text in the report is redacted (string literals → `?`).
- Every finding cites its query, and dollar figures say whether the rate was assumed.

Record the results (edition, agent and model, pass/fail per row) in your PR.
