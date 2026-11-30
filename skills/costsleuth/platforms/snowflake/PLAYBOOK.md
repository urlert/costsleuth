# Snowflake playbook

This file maps the core method's phases (SKILL.md) to Snowflake. Read it top to bottom once. Then work through the phases, opening [patterns.md](patterns.md) for the patterns you're checking and [setup.md](setup.md) if access isn't configured.

All queries are in `queries/`. Each file has a header (purpose, views, parameters, output) and labeled parts. `05 [A]` means part `[A]` of `05_warehouse_utilization.sql`; the runner calls it `05A`. Fallback variants carry a digit, e.g. `09 [B2]`. Run only the parts the funnel calls for.

## Running queries

### Option 1: the costsleuth runner (recommended)

`scripts/sfrun.py` (in this folder) runs labeled parts in **one Snowflake session per call**. Its benefits:
- **One login per batch.** SSO users get one browser login per call instead of one per query.
- **Read-only allowlist enforced in code.** Anything else is refused before connecting.
- **Placeholders filled from `--set`.** Unfilled ones are refused.
- **Session limits and tagging:** a per-statement timeout, and every query tagged `QUERY_TAG = 'costsleuth'`.
- **Keeps going after errors.** It prints one compact JSON line per statement and a summary line with elapsed time and estimated credits.

```bash
python3 <this folder>/scripts/sfrun.py -c costsleuth --set LOOKBACK_DAYS=30 01A 01B 01C 02A 03A 05A 05B
python3 <this folder>/scripts/sfrun.py -c costsleuth --sql "SELECT ..."     # your own follow-up query
python3 <this folder>/scripts/sfrun.py --list                               # parts and their placeholders
python3 <this folder>/scripts/sfrun.py --print 04B --set WAREHOUSE_NAME=BI_WH --set CURRENT_AUTO_SUSPEND_S=600
```

- **Batch per phase** to keep logins and round trips down. The runner gives `00B` its own 60 s limit, so all of preflight can be one batch. `--part-timeout 04B=600` sets a limit for any other part.
- **Output:** one JSON record per statement on stdout, with `reads` naming the usage views it read (so a failed `00F` probe names its view). Errors come as one line, with the whole Snowflake message. The connector's own messages (e.g. SSO login prompts) go to stderr.
- `--personal-user` for the "own user" setup. The runner then starts the session with `USE SECONDARY ROLES NONE`.
- **Exit codes:**
  - 0: all ok
  - 1: some statements failed (read their records)
  - 2: refused (safety or a missing placeholder)
  - 3: connector or connection problem
- **It needs `snowflake-connector-python`.** If it's missing, the runner's error names the Python bundled with the Snowflake CLI, which already has the connector (Homebrew/pipx installs); run `sfrun.py` with that. Otherwise use `uv run --with snowflake-connector-python python3 .../sfrun.py ...`, or ask the user to install it. Don't install packages without asking.

### Option 2: Snowflake CLI

Always use a **quoted heredoc**, because the SQL contains `$` and `$$` that the shell would otherwise expand:
```bash
snow sql -c costsleuth --format JSON --stdin <<'SQL'
SELECT ... ;
SELECT ... ;
SQL
```

Several statements in one heredoc share one session (and one SSO login). A failing statement may stop the rest, so run probes (`00F`) individually. Fill placeholders yourself, or use `sfrun.py --print`, which fills and checks them.

### Option 3: MCP tool

Pass the statement text, one statement per call. `03 [B]` needs two statements in one session; use `03 [A]` or `03 [C]` instead. If Python is available, `sfrun.py --print` gives you filled and checked SQL.

**Neither tooling available:** stop and point the user to [setup.md](setup.md). Don't improvise connections, and never ask for credentials in the chat.

**Personal-user connections** (setup.md, "Alternative: your own user"): with the runner, pass `--personal-user`. Otherwise start **every** call with `USE SECONDARY ROLES NONE;` in the same session as the statement, preflight included. If the tool can't do either, stop and recommend the service user.

### Placeholders

| Placeholder | Value | Runner default |
|---|---|---|
| `$LOOKBACK_DAYS` | Integer days | 30 |
| `$QH_DAYS` | Days for parts that read `QUERY_HISTORY` (see §Large accounts) | = `LOOKBACK_DAYS` |
| `$QH_FILTER` | Extra predicate for heavy query-history parts, e.g. `warehouse_name IN ('A','B')` | `TRUE` |
| `$WAREHOUSE_NAME` | Exact warehouse name from `02 [A]` (goes inside the existing quotes) | — |
| `$CURRENT_AUTO_SUSPEND_S` | That warehouse's `auto_suspend` from `03`; `86400` if NULL | — |
| `$ROLE_NAME` | `primary_role` from `00 [A]` | — |
| `$EXCLUDE_USERS` | Quoted list of automation users to hide in `03 [E]` | `''` |
| `$MODEL_IDENTIFIER` | A dbt `node_id` or table name from `08 [A]` | — |
| `$TABLE_NAMES` | Uppercase quoted list from `09 [B]`/`[G]`, e.g. `'DB.SCH.T1', 'DB.SCH.T2'` | — |
| `$ADAPTIVE_WAREHOUSES` / `$ADAPTIVE_DAYS` | For `02 [B]`: quoted list of the `ADAPTIVE` warehouses from `03 [A]`, and its window | — / 1 |
| `$TAG_KEY` | For `13 [D]`: a JSON key seen in `13 [C]` tag shapes, e.g. `accountId` | — |
| `$QUERY_IDS`, `$MIN_START`, `$MAX_START` | For `06 [D]`: query IDs (quoted list) and the earliest/latest of their start times | — |
| `$UNUSED_DAYS` / `$MIN_TABLE_GB` | Unused-table window and size floor | 90 / 10 |

Don't touch `$$…$$` (string quoting) or `$1` (flow-operator reference). Those are Snowflake syntax. If you see `Session variable '$X' does not exist`, you missed a placeholder.

### Read-only, Snowflake specifics

On top of [safety.md](../../safety.md), the following are also allowed:
- `USE SECONDARY ROLES NONE` (it only removes privileges; never `USE SECONDARY ROLES ALL` or `USE ROLE`)
- the `->>` flow operator when every statement in the chain is `SHOW` or `SELECT`
- `RESULT_SCAN(LAST_QUERY_ID())`
- `SHOW GRANTS`
- `CURRENT_*()` context functions

The runner sets its timeout and query tag as connection parameters. For a part with its own limit (e.g. `00B`), it issues a fixed `ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = <n>` itself. You never issue `ALTER SESSION` yourself. The `SNOWFLAKE.ACCOUNT_USAGE` / `ORGANIZATION_USAGE` views are the only data you read.

## Windows and latency

- Every query uses the window `[CURRENT_DATE − N days, CURRENT_DATE)`. Today is excluded because it's partial. "Previous window" means the N days before that.
- Parts that read `QUERY_HISTORY` use `$QH_DAYS`, which is the same as the lookback unless you're in large-account mode. When `QH_DAYS` is shorter, scale their results by `30 / QH_DAYS` for monthly figures and say so.
- Usage views lag:

  | View | Lag |
  |---|---|
  | `QUERY_HISTORY` | up to 45 min |
  | `QUERY_METERING_HISTORY` | up to 1 h |
  | Metering views | up to 3 h (attributed and cloud-services columns up to 6 h) |
  | `ACCESS_HISTORY`, `DYNAMIC_TABLE_REFRESH_HISTORY` | up to 3 h |
  | `QUERY_ATTRIBUTION_HISTORY` | up to 8 h |
  | Storage views | up to 2 h |
  | `ORGANIZATION_USAGE` | up to 72 h |

  If you run early in the day, yesterday may be incomplete. Say so if the last day looks low.
- Timestamps are in the session's time zone.

## Large accounts

**Switch to this mode when any of these is true:**
- `00 [C]` shows more than about **1M `QUERY_HISTORY` rows** in `rows_last_full_day`;
- any statement runs longer than about 2 minutes;
- the account has hundreds of thousands of tables.

**Then:**
1. **Set `QH_DAYS=7`**, or `3` above about 5M rows/day. Every part that reads `QUERY_HISTORY` follows it. Keep `LOOKBACK_DAYS` for the metering, storage and serverless parts, which are small.
2. **Prefer attribution-based parts:** `06 [A]`/`[B]`, `07 [A]`, `12 [C]`, `13 [A]`/`[C]`.
3. **Narrow with `$QH_FILTER`** to the top warehouses from `02 [A]` (e.g. `warehouse_name IN ('ETL_WH','BI_WH')`), or to the dbt service user for `08`.
4. **Fetch query text separately.** Ranking parts don't read query text for the whole window: their samples come from the last day only. For any other row, fetch the text with `06 [D]` using `last_query_id` / `last_start`.
5. **Skip the heaviest parts unless the funnel points there.** That's `07 [D]`, `11 [A]` and `02 [B]`.
   - For `11 [A]`, start with `UNUSED_DAYS=30`.
   - `02 [B]` defaults to one day and only the `ADAPTIVE` warehouses. If it still times out, report Adaptive Warehouse cost from `02 [A]` and note the per-query gap.
6. **Label the windows.** Findings built from `QH_DAYS` parts and findings built from metering parts cover different periods. Set each finding's `window` in the findings JSON (e.g. `"query history: last 3 days, scaled ×10"`), and the tenant table's compute/storage windows (report/findings-format.md).
7. **A larger warehouse needs the user's explicit OK** and an agreed credit budget, and a human resizes `COSTSLEUTH_WH` (the role can't). Narrow first.

## Rates and billing rules

**Price per credit.** Use the user's rate, or `00 [G]` if it returns data. Otherwise assume **$3.00/credit** (roughly the US on-demand Enterprise list price; Standard is ~$2, Business Critical ~$4) and label every dollar figure as assumed. **Storage:** use the user's rate or assume **$23/TB-month** (capacity pricing; on-demand is higher, ~$40). Rates vary by region, cloud and contract.

**Credits per hour, standard warehouses** (Snowflake Service Consumption Table; verify against the current version):

| Size | XS | S | M | L | XL | 2XL | 3XL | 4XL | 5XL | 6XL |
|---|---|---|---|---|---|---|---|---|---|---|
| Gen1 | 1 | 2 | 4 | 8 | 16 | 32 | 64 | 128 | 256 | 512 |
| Gen2 (AWS, GCP) | 1.35 | 2.7 | 5.4 | 10.8 | 21.6 | 43.2 | 86.4 | 172.8 | — | — |
| Gen2 (Azure) | 1.25 | 2.5 | 5 | 10 | 20 | 40 | 80 | 160 | — | — |

- **Snowpark-optimized:** depends on `resource_constraint` (see `03`). `MEMORY_1X` is the same as Gen1. `MEMORY_16X` is Medium = 6, then doubling. x86 variants cost slightly more.
- **Interactive warehouses** bill a **60-minute minimum** per start or resume.
- **Adaptive Warehouses** (`type = ADAPTIVE`) use query-based billing. They have no size or idle time to tune, and no per-query attribution; their per-query credits are in `QUERY_METERING_HISTORY` (`02 [B]`).
- Check `03` (`generation`, `type`, `resource_constraint`) before converting time to credits.

**Billing rules that matter for findings:**
- Warehouses bill per second, **with a 60-second minimum each time they start or resume**. Each running cluster of a multi-cluster warehouse bills separately.
- **Cloud services** are billed only for the part above 10% of the day's warehouse compute (`credits_billed` already includes this adjustment).
- Serverless features (clustering, search optimization, MVs, serverless tasks, Snowpipe, QAS, …) appear directly in credits in the views. Dynamic tables refresh on a user warehouse, so their cost is inside warehouse spend.
- **Storage** is billed on average daily bytes per month (active + Time Travel + Fail-safe + stages). **Data transfer** is billed per TB, depending on source and destination.

**Estimated query credits** (the fallback parts) = `execution_time` × the Gen1 credits/hour for the warehouse size. Multiply by 1.35 or 1.25 for Gen2. The estimate **over-counts concurrent queries** (they share one warehouse) and **excludes idle time**: use it to rank, never as a total. Prefer `QUERY_ATTRIBUTION_HISTORY` when it's available. It excludes idle time, queries of about 100 ms or less, and Adaptive Warehouses.

## Phase 0: Preflight

1. Ask the SKILL.md preflight questions in one message.
2. Run `00A`–`00F` as one runner batch: the runner limits `00B` to 60 s on its own. With other tools, run `00A` first, then `00B` alone with a short timeout, then the rest. Check `00A` first. **Stop (safety.md §2) if:**
   - `secondary_roles` lists any role or `ALL`, or
   - `primary_role` is an admin role: `ACCOUNTADMIN`, `SYSADMIN`, `SECURITYADMIN`, `USERADMIN`, `ORGADMIN` or `GLOBALORGADMIN`.
3. Check `00B`. Everything it returns has to fit one of these:

   | Fine | Not read-only, stop |
   |---|---|
   | `USAGE` on `WAREHOUSE`, `DATABASE_ROLE SNOWFLAKE.*`, and Option B's `DATABASE` / `SCHEMA` / `MCP SERVER` | `OWNERSHIP` |
   | `IMPORTED PRIVILEGES` on `DATABASE SNOWFLAKE` | `CREATE *`, `MODIFY`, `OPERATE` |
   | `MONITOR USAGE` on `ACCOUNT`; `MONITOR` on warehouses | `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE` |
   | | `APPLY *`, `MANAGE GRANTS`, `EXECUTE TASK`, `ALL` |

   If the role inherits another role (`USAGE` on `ROLE x`), inspect that one with `SHOW GRANTS TO ROLE x` (one level, same timeout), or ask the user.

   **If `00B` times out or errors** (roles with thousands of grants can hang it), don't retry it in other forms. Instead:
   1. Tell the user the grants couldn't be verified, and why.
   2. Confirm that `00A` passed: a non-admin role and no secondary roles.
   3. Ask the user to confirm the role is read-only (e.g. it's the `COSTSLEUTH_RO` role from setup.md, or they checked its grants in Snowsight).
   4. Continue only after they confirm, and note "grants not verified" in the report's caveats.
4. `00C` gives freshness and **scale** (`rows_last_full_day`): decide on large-account mode now. `00D`/`00E` say whether attribution and access history are populated. `00F` probes every view: a failed probe (its record's `reads` names the view) means the role can't read it:

   | Missing or empty | Use instead |
   |---|---|
   | `QUERY_ATTRIBUTION_HISTORY` (error, or 0 rows in `00D`) | `06 [C]`, `07 [B]`, `08 [A]`, `13 [B]`; skip `12 [C]`; say "estimated" |
   | `ACCESS_HISTORY` (error, or 0 rows in `00E`) | `11 [B]` (low confidence); skip `09 [C]` |
   | `TABLES` | `09 [B2]`, `10 [B2]`, `11 [A2]`; `11 [B]` is unavailable |
   | `SESSIONS` | Skip `04 [D]`; attribute by user, role and query tag |
   | `QUERY_METERING_HISTORY` | No Adaptive Warehouses to check; skip `02 [B]` |
   | `DYNAMIC_TABLE_REFRESH_HISTORY` / `QUERY_ACCELERATION_HISTORY` | Skip `09 [G]` / `09 [H]` |
   | `SEARCH_OPTIMIZATION_HISTORY` / `MATERIALIZED_VIEW_REFRESH_HISTORY` | Remove that `UNION ALL` branch from `09 [B]` |
   | Anything else | Record the gap; skip the parts that need it |

5. `00G`: if it errors (it usually does), don't report an error. Just use the user's or the assumed rate.
6. Write down the assumptions (rate, windows, large-account mode, gaps) for the report's caveats.

## Phase 1: Spend overview

- Run `01A` (credits by service type, current vs. previous) and `01B` (daily trend), plus `01C` for storage. Run `01D` only if transfer could matter (multi-region setups, replication, external functions, or the user mentions egress).
- Build the breakdown table:
  - **compute**: `WAREHOUSE_METERING`
  - **serverless**: all other service types
  - **cloud services**: billed
  - **storage**: TB × rate
  - **transfer**
- Compute the monthly run-rate.
- **Why did it jump?** Rank service types by the delta in `[A]`, date the change in `[B]`, then explain it with `02 [A]` (warehouse deltas, `first_hour_seen` for new warehouses) and `03 [D]`/`[E]` (config changes on those dates).
- Focus later phases on categories ≥ 5% of spend or growing quickly.

## Phase 2: Compute resources

1. Run `02A`. Pick the warehouses making up ~80% of compute (no more than 5), plus any with a large delta. Reconcile: `credits_attributed_queries + idle_credits = credits_compute`. If a warehouse has `hours_missing_attribution` or is `ADAPTIVE` in `03`, ignore its idle figures. Run `02B` with those warehouses in `$ADAPTIVE_WAREHOUSES`. It's heavy on large accounts; if it times out, keep `02A`'s credits and note the gap.
2. Run `03A` (or `03B`/`03C`) for configuration, and `03D` for who changes it.
   - If SHOW is refused (some MCP read-only modes), ask the user to paste `SHOW WAREHOUSES` output from Snowsight, or record a data gap.
   - If one automation user dominates `03D`, check SF17 before recommending any warehouse setting, and pass that user in `$EXCLUDE_USERS` to `03E`.
3. Run `05A` and `05B` once for all warehouses.
4. For each top warehouse, drill only where there's a signal:

   | Signal | Run | Check |
   |---|---|---|
   | High idle, long or NULL auto-suspend | `04A`, `04B` | SF1 |
   | Awake most hours | `04C` (and `04D` if `SESSIONS` is available) | SF4 |
   | Medium+ with a small-query workload | — | SF2 |
   | Remote spill | — | SF3 |
   | Multi-cluster | `05C`, `05D` | SF10 |
   | Dev/test naming, or production users on a dev warehouse | `04C` | SF14 |
   | New in the window (`first_hour_seen`) and running most hours | `04A`, `04C` | SF20 |
   | Settings changed by an automated tool (`03D`) | — | SF17 |

## Phase 3: Workloads

- Run `06A`/`06B` (or `06C`) for the single most expensive queries and procedures/tasks, and `07A` (or `07B`) for recurring fingerprints. Run `07C` for exact repeats (SF5).
- Run `07D` only when the top of `07A`/`07B` is dominated by fingerprints with `runs` = 1 or 2. That pattern means unique IDs in the query text are splitting one workload into many.
- **Always run `12A`/`12B`** (and `12C` with attribution): compute burned by failed, timed-out and cancelled queries (SF16).
- **Multi-tenant accounts** (one database per customer), or when the user asks who the cost is for:
  - Run `13A` (or `13B`) and `13C`. `13C` groups query tags by shape, with IDs stripped.
  - If the tags are JSON with a tenant key, run `13D` with `$TAG_KEY` (e.g. `accountId`).
  - Add the "Cost by database / tenant" report section, with storage per database from `10A`. Its window usually differs from compute's, so label both.
- Attribute every top workload: user or service account, role, `query_tag`, warehouse, and the tool if known. Name service users by what they are (e.g. "the Looker service user").
- Queries of ~100 ms or less are missing from attribution. High volumes of them show up as warehouse idle time (SF4) and cloud services (SF11), not here.
- Check SF7 (`scan_ratio`), SF3 (spill), SF5 (repeats) and SF15 (advisory).

## Phase 4: Pipeline patterns

- Run `08A` (and `08B` when attribution exists). On large accounts, set `$QH_FILTER` to the dbt user or warehouse first, because detection scans query text. Rank by `[B]` if you have it, otherwise by `[A]` as a relative ranking.
- **No dbt queries found:** say so. Look for other orchestrators (Airflow, Fivetran, Matillion, tasks) through `query_tag`, service users and `06B` root queries.
- For the top full-rebuild models, run `08C` (SF6). A MERGE with a `scan_ratio` near 1 points to SF7 (`incremental_predicates`). Expensive `test.` nodes are worth a line: tests scanning whole large tables on every run.
- Cross-check models against `11A` `WRITE-ONLY` if that ran.

## Phase 5: Hidden costs

- Run `09A`.
- Run `09B` (or `09B2`), and then `09C` with the table names, only if table features (clustering, search optimization, MVs) are material.
- Run `09D` always (it's cheap). Run `09E` only if cloud services are actually billed.
- Run `09F` if `PIPE` is material.
- Run `09G` if the account uses dynamic tables (SF18). Their cost hides inside warehouse spend, so `09A` won't show it.
- Run `09H` if `QUERY_ACCELERATION` shows up in `09A` (SF19).
- Patterns: SF8, SF9, SF11, SF18, SF19.

## Phase 6: Storage

- Go deeper only if storage is ≥ 5% of spend, growing fast, or the user asks. Run `10A`, then `10B` (or `10B2`) and `10C` (SF13: churn and retention; `[C]` catches tables rebuilt with `CREATE OR REPLACE`).
- Run `11A` (Enterprise; or `11A2` without `TABLES`, or `11B` on Standard) only if large tables exist. **`11A` is the heaviest query.** On big accounts, start with `$UNUSED_DAYS = 30`.
- Never recommend dropping anything without owner confirmation (SF12).

## Phase 7: Report

Follow [report-template.md](../../report-template.md):
- Explain Snowflake terms once: credit, warehouse, auto-suspend, Time Travel / Fail-safe.
- Record the investigation's own cost in the appendix: sum the runner's `est_credits` summary lines. Without the runner, use X-Small = 1 credit/hour while running, plus a 60 s tail per resume.

## Rules of thumb: where to look closer

These are prompts to investigate, not findings.

| Signal | Look closer when | Source |
|---|---|---|
| Idle share | > 30% (always-on BI warehouses often run 50–80%) | 02 [A] |
| Auto-suspend | > 300 s or NULL | 03 |
| Uptime | > 60% of hours for a workload that isn't 24/7 | 02 [A] |
| Small queries on Medium+ | `share_exec_time_small` > 0.5, `share_under_1s` > 0.8 | 05 [A] |
| Local spill | > 10% of queries | 05 [A] |
| Remote spill | any recurring | 05 [A], 07 |
| Queueing | > 10% of queries, or `avg_queued_load` > 0.5 | 05 [A][B] |
| Failed work | failed/timed-out credits > 5% of a warehouse's, or a fingerprint with `failure_rate` > 0.2 | 12 |
| Cloud services | billed on more than a few days a month | 09 [D] |
| Pruning | `scan_ratio` > 0.8 with > 1,000 partitions | 07 |
| Reclustering | > 4× table size per month | 09 [B] |
| Dynamic tables | mostly `FULL` refreshes, or `target_lag_sec` far below how often anyone reads the table | 09 [G] |
| Query Acceleration | QAS credits > ~10% of the warehouse's, or few accelerated fingerprints | 09 [H] |
| Churn | Time Travel + Fail-safe > active bytes on large tables | 10 [B][C] |
| Unused | > 10 GB with no reads in 90 days | 11 |
| dbt rebuilds | table model rebuilt daily+ while growing < 5% per run | 08 |

## Budget

- **Budget in credits and time, not in statement counts.** The default is **≤ 1 credit**, about 60 minutes of X-Small runtime. Keep a running total from the runner's summary lines.
- On large accounts, agree a budget with the user before the heavy parts (e.g. 2–5 credits), and use §Large accounts.
- The warehouse has a 10-minute statement timeout and a resource monitor (setup.md). The runner adds its own per-statement timeout (default 300 s).
- The heavy parts are:
  - `02B` (`QUERY_METERING_HISTORY`) on large accounts;
  - `11A` and `09C`, which flatten `ACCESS_HISTORY`;
  - `07D` and `08`, which scan query text;
  - `04B`, a window function over one warehouse's queries.

  Run them only when the funnel points there.
- If a statement times out, narrow it with a shorter `QH_DAYS`, `$QH_FILTER` or one warehouse. Don't retry it as is.

## Errors and fallbacks

| Error | Meaning | Do |
|---|---|---|
| `Object ... does not exist or not authorized` | Missing grant, or a feature/edition not available | Record a data gap; use the fallback part |
| `Session variable '$X' does not exist` | A placeholder wasn't replaced | Replace it and re-run (the runner prevents this) |
| `invalid identifier` on a SHOW column | Column not in this account's SHOW output | Drop that column from the select |
| Flow operator / `->>` rejected | Tool doesn't support it | `03 [B]`, then `03 [C]` |
| `SHOW` refused by the tool | MCP read-only mode allows only SELECT | Ask the user to paste `SHOW WAREHOUSES` from Snowsight |
| Statement canceled / timeout (errno 604 or 630) | Query too heavy for the timeout | Narrow the window or scope (§Large accounts) |
| Runner exit 2 | Refused: unsafe statement or missing placeholder | Fix the input; never work around the allowlist |
| Runner exit 3 | Connector missing or connection failed | See the message; for SSO, setup.md §SSO |
| Attribution / `ACCESS_HISTORY` returns 0 rows | Not populated (edition, or no data yet) | Use the fallbacks; say so in caveats |
