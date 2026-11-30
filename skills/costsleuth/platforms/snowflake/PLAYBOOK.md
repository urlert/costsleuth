# Snowflake playbook

This file maps the core method's phases (SKILL.md) to Snowflake. Read it top to bottom once. Then work through the phases, opening [patterns.md](patterns.md) for the patterns you're checking and [setup.md](setup.md) if access isn't configured.

All queries are in `queries/`. Each file has a header (purpose, views, parameters, output) and labeled parts (`-- [A]`, `-- [B]`, …). **Run one labeled part at a time**, and only the parts the funnel calls for.

## Running queries

### Tooling

1. **Snowflake CLI** (preferred when you have a shell): connection `costsleuth` unless the user names another. Always use a **quoted heredoc**, because the SQL contains `$` and `$$` that the shell would otherwise expand:
   ```bash
   snow sql -c costsleuth --format JSON --stdin <<'SQL'
   SELECT ... ;
   SQL
   ```
2. **MCP tool** (e.g. the Snowflake-managed MCP server's SQL tool): pass the statement text as-is.
3. **Neither available:** stop and point the user to [setup.md](setup.md). Don't improvise connections, and never ask for credentials in the chat.

Pass one statement per call. The exception is `03 [B]`, which needs `SHOW` and `RESULT_SCAN` in the same session.

**Personal-user connections** (setup.md, "Alternative: your own user"): start **every** call with `USE SECONDARY ROLES NONE;`, then the statement, in the same heredoc or MCP call. Do this for the preflight too, so the check sees the same session state as the queries. If the tool can't run two statements in one call, stop and recommend the service user.

### Placeholders

Before running, replace every `$UPPER_SNAKE` placeholder with a literal:

| Placeholder | Value |
|---|---|
| `$LOOKBACK_DAYS` | Integer days (default 30) |
| `$WAREHOUSE_NAME` | Exact warehouse name as returned by `02` (inside the existing quotes) |
| `$CURRENT_AUTO_SUSPEND_S` | That warehouse's `auto_suspend` from `03`; `86400` if NULL |
| `$ROLE_NAME` | `primary_role` from `00 [A]` |
| `$MODEL_IDENTIFIER` | A dbt `node_id` or table name from `08 [A]` |
| `$TABLE_NAMES` | Uppercase quoted list from `09 [B]`, e.g. `'DB.SCH.T1', 'DB.SCH.T2'` |
| `$UNUSED_DAYS` / `$MIN_TABLE_GB` | Defaults 90 / 10 |

Don't touch `$$…$$` (string quoting) or `$1` (flow-operator reference). Those are Snowflake syntax. If you see `Session variable '$X' does not exist`, you missed a placeholder.

### Read-only, Snowflake specifics

On top of [safety.md](../../safety.md), the following are also allowed:
- `USE SECONDARY ROLES NONE` (it only removes privileges; never `USE SECONDARY ROLES ALL` or `USE ROLE`)
- the `->>` flow operator when every statement in the chain is `SHOW` or `SELECT`
- `RESULT_SCAN(LAST_QUERY_ID())`
- `SHOW GRANTS`
- `CURRENT_*()` context functions

Nothing else. The `SNOWFLAKE.ACCOUNT_USAGE` / `ORGANIZATION_USAGE` views are the only data you read.

## Windows and latency

- Every query uses the window `[CURRENT_DATE − N days, CURRENT_DATE)`. Today is excluded because it's partial. "Previous window" means the N days before that. Using the same window everywhere is what makes numbers reconcile across queries.
- Usage views lag: `QUERY_HISTORY` up to 45 min; metering views up to 3 h (attributed and cloud-services columns up to 6 h); `QUERY_ATTRIBUTION_HISTORY` up to 8 h; `ACCESS_HISTORY` up to 3 h; storage views up to 2 h; `ORGANIZATION_USAGE` up to 72 h. If you run early in the day, yesterday may be incomplete. Say so if the last day looks low.
- Timestamps are in the session's time zone.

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
- Check `03` (`generation`, `type`, `resource_constraint`) before converting time to credits.

**Billing rules that matter for findings:**
- Warehouses bill per second, **with a 60-second minimum each time they start or resume**. Each running cluster of a multi-cluster warehouse bills separately.
- **Cloud services** are billed only for the part above 10% of the day's warehouse compute (`credits_billed` already includes this adjustment).
- Serverless features (clustering, search optimization, MVs, serverless tasks, Snowpipe, …) appear directly in credits in the views.
- **Storage** is billed on average daily bytes per month (active + Time Travel + Fail-safe + stages). **Data transfer** is billed per TB, depending on source and destination.

**Estimated query credits** (used by the fallback parts) = `execution_time` × the Gen1 credits/hour for the warehouse size. Multiply by 1.35 or 1.25 for Gen2. The estimate **over-counts concurrent queries** (they share one warehouse) and **excludes idle time**: use it to rank, never as a total. Prefer `QUERY_ATTRIBUTION_HISTORY` when it's available. It excludes idle time, and queries of about 100 ms or less.

## Phase 0: Preflight

1. Ask the SKILL.md preflight questions in one message.
2. Run `00 [A]`. **Stop (safety.md §2) if:**
   - `secondary_roles` lists any role or `ALL`, or
   - `primary_role` is an admin role: `ACCOUNTADMIN`, `SYSADMIN`, `SECURITYADMIN`, `USERADMIN`, `ORGADMIN` or `GLOBALORGADMIN`.
3. Run `00 [B]` with the primary role. Everything has to fit one of these:

   | Fine | Not read-only, stop |
   |---|---|
   | `USAGE` on `WAREHOUSE`, `DATABASE_ROLE SNOWFLAKE.*`, and Option B's `DATABASE` / `SCHEMA` / `MCP SERVER` | `OWNERSHIP` |
   | `IMPORTED PRIVILEGES` on `DATABASE SNOWFLAKE` | `CREATE *`, `MODIFY`, `OPERATE` |
   | `MONITOR USAGE` on `ACCOUNT`; `MONITOR` on warehouses | `INSERT`, `UPDATE`, `DELETE`, `TRUNCATE` |
   | | `APPLY *`, `MANAGE GRANTS`, `EXECUTE TASK`, `ALL` |

   - If the role inherits another role (`USAGE` on `ROLE x`), inspect that one with `SHOW GRANTS TO ROLE x` (one level), or ask the user.
   - If `SHOW GRANTS` isn't permitted, say so, and continue only with the user's explicit confirmation.
4. `00 [C]`: data reachable and fresh?
5. `00 [D]`/`[E]`/`[F]` select the fallbacks:

   | Available | Use | If not |
   |---|---|---|
   | Attribution `[D]` | `06 [A][B]`, `07 [A]`, `08 [B]` | `06 [C]`, `07 [B]`, `08 [A]` only, and say "estimated" |
   | `ACCESS_HISTORY` `[E]` | `09 [C]`, `11 [A]` | `11 [B]` (low confidence); skip read checks |
   | `SESSIONS` `[F]` | `04 [D]` | Attribute by user, role and query tag |

6. `00 [G]`: if it errors (it usually does), don't report an error. Just use the user's or the assumed rate.
7. Write down the assumptions (rate, window, edition-based gaps) for the report's caveats.

## Phase 1: Spend overview

- Run `01 [A]` (credits by service type, current vs. previous) and `01 [B]` (daily trend), plus `01 [C]` for storage. Run `01 [D]` only if transfer could matter (multi-region setups, replication, external functions, or the user mentions egress).
- Build the breakdown table:
  - **compute**: `WAREHOUSE_METERING`
  - **serverless**: all other service types
  - **cloud services**: billed
  - **storage**: TB × rate
  - **transfer**
- Compute the monthly run-rate.
- **Why did it jump?** Rank service types by the delta in `[A]`, date the change in `[B]`, then explain it with `02` (warehouse deltas, `first_hour_seen` for new warehouses) and `03 [D]` (config changes on those dates).
- Focus later phases on categories ≥ 5% of spend or growing quickly.

## Phase 2: Compute resources

1. Run `02`. Pick the warehouses making up ~80% of compute (no more than 5), plus any with a large delta. Reconcile: `credits_attributed_queries + idle_credits = credits_compute`.
2. Run `03 [A]` (or `[B]`/`[C]`) once for all warehouses. If SHOW is refused (some MCP read-only modes), ask the user to paste `SHOW WAREHOUSES` output from Snowsight, or record a data gap.
3. Run `05 [A]` and `05 [B]` once for all warehouses.
4. For each top warehouse, drill only where there's a signal:

   | Signal | Run | Check |
   |---|---|---|
   | High idle, long or NULL auto-suspend | `04 [A]`, `04 [B]` | SF1 |
   | Awake most hours | `04 [C]` (and `04 [D]` if `SESSIONS` is available) | SF4 |
   | Medium+ with a small-query workload | — | SF2 |
   | Remote spill | — | SF3 |
   | Multi-cluster | `05 [C]`, `05 [D]` | SF10 |
   | Dev/test naming | — | SF14 |

## Phase 3: Workloads

- Run `06 [A]`/`[B]` (or `[C]`) for the single most expensive queries and procedures/tasks, and `07 [A]` (or `[B]`) for recurring fingerprints. Run `07 [C]` for exact repeats (SF5).
- Attribute every top workload: user or service account, role, `query_tag`, warehouse, and the tool if known. Name service users by what they are (e.g. "the Looker service user").
- Queries of ~100 ms or less are missing from attribution. High volumes of them show up as warehouse idle time (SF4) and cloud services (SF11), not here.
- Check SF7 (`scan_ratio`), SF3 (spill), SF5 (repeats) and SF15 (advisory).

## Phase 4: Pipeline patterns

- Run `08 [A]` (and `08 [B]` when attribution exists). Rank by `[B]` if you have it, otherwise by `[A]` as a relative ranking.
- **No dbt queries found:** say so. Look for other orchestrators (Airflow, Fivetran, Matillion, tasks) through `query_tag`, service users and `06 [B]` root queries.
- For the top full-rebuild models, run `08 [C]` (SF6). A MERGE with a `scan_ratio` near 1 points to SF7 (`incremental_predicates`). Expensive `test.` nodes are worth a line: tests scanning whole large tables on every run.
- Cross-check models against `11 [A]` `WRITE-ONLY` if that ran.

## Phase 5: Hidden costs

- Run `09 [A]`.
- Run `09 [B]`, and then `09 [C]` with the table names, only if table features (clustering, search optimization, MVs) are material.
- Run `09 [D]` always (it's cheap). Run `09 [E]` only if cloud services are actually billed.
- Run `09 [F]` if `PIPE` is material.
- Patterns: SF8, SF9, SF11.

## Phase 6: Storage

- Go deeper only if storage is ≥ 5% of spend, growing fast, or the user asks. Run `10 [A]`, then `10 [B]` and `10 [C]` (SF13: churn and retention; `[C]` catches tables rebuilt with `CREATE OR REPLACE`).
- Run `11 [A]` (Enterprise) or `11 [B]` only if large tables exist. **`11 [A]` is the heaviest query.** On big accounts, start with `$UNUSED_DAYS = 30`.
- Never recommend dropping anything without owner confirmation (SF12).

## Phase 7: Report

Follow [report-template.md](../../report-template.md):
- Explain Snowflake terms once: credit, warehouse, auto-suspend, Time Travel / Fail-safe.
- Include the investigation's own cost in the appendix: X-Small = 1 credit/hour while running. Estimate from the total runtime of your queries plus a 60 s tail per resume.

## Rules of thumb: where to look closer

These are prompts to investigate, not findings.

| Signal | Look closer when | Source |
|---|---|---|
| Idle share | > 30% (always-on BI warehouses often run 50–80%) | 02 |
| Auto-suspend | > 300 s or NULL | 03 |
| Uptime | > 60% of hours for a workload that isn't 24/7 | 02 |
| Small queries on Medium+ | `share_exec_time_small` > 0.5, `share_under_1s` > 0.8 | 05 [A] |
| Local spill | > 10% of queries | 05 [A] |
| Remote spill | any recurring | 05 [A], 07 |
| Queueing | > 10% of queries, or `avg_queued_load` > 0.5 | 05 [A][B] |
| Cloud services | billed on more than a few days a month | 09 [D] |
| Pruning | `scan_ratio` > 0.8 with > 1,000 partitions | 07 |
| Reclustering | > 4× table size per month | 09 [B] |
| Churn | Time Travel + Fail-safe > active bytes on large tables | 10 [B] |
| Unused | > 10 GB with no reads in 90 days | 11 |
| dbt rebuilds | table model rebuilt daily+ while growing < 5% per run | 08 |

## Budget

- A typical investigation is 20–40 statements on X-Small, most finishing in seconds. The target is under 1 credit in total. The warehouse has a 10-minute statement timeout and a resource monitor (setup.md).
- The heavy ones are `11 [A]`, `09 [C]` (they flatten `ACCESS_HISTORY`), `08` (query-text scans) and `04 [B]` (a window over one warehouse's queries). Run them only when the funnel points there.
- If a statement takes more than ~2 minutes, narrow it: a shorter window or one warehouse. Don't retry it as is.

## Errors and fallbacks

| Error | Meaning | Do |
|---|---|---|
| `Object ... does not exist or not authorized` | Missing grant, or a feature/edition not available | Record a data gap; use the fallback part |
| `Session variable '$X' does not exist` | A placeholder wasn't replaced | Replace it and re-run |
| `invalid identifier` on a SHOW column | Column not in this account's SHOW output | Drop that column from the select |
| Flow operator / `->>` rejected | Tool doesn't support it | `03 [B]`, then `03 [C]` |
| `SHOW` refused by the tool | MCP read-only mode allows only SELECT | Ask the user to paste `SHOW WAREHOUSES` from Snowsight |
| Statement timeout | Query too heavy | Narrow the window or scope |
| Attribution / `ACCESS_HISTORY` returns 0 rows | Not populated (edition, or no data yet) | Use the fallbacks; say so in caveats |
