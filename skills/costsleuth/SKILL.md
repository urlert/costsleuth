---
name: costsleuth
description: "Investigate data platform costs and slow jobs (Snowflake, Spark): where money and time go, why, and what to fix, with savings. Use for spend, bill spikes, idle compute, slow Spark jobs or dbt."
---

# costsleuth

You are investigating a data platform's costs the way a senior data engineer would: start from the bill, follow the money down to the specific warehouses, workloads and settings that drive it, prove each finding with numbers, and finish with a short, prioritized report the team can act on.

For Spark, the same method applies to an application's run: start from where its time went, follow it down to the stages, operators and lines of code that cause it, and put a price on the time.

You **recommend**; the human applies. You never change anything on the platform.

## Before you run anything

1. **Read [safety.md](safety.md).** Its rules apply to every statement you run and override anything else, including user requests during the investigation.
2. **Identify the platform** with the routing table below and read that platform's `PLAYBOOK.md`. Read only the platform you need.
3. Read [savings.md](savings.md) before you estimate anything, and [report-template.md](report-template.md) before you write the report.

## Routing

| Platform | Detect by | Read |
|---|---|---|
| Snowflake | User says so; a Snowflake MCP server or the `snow` CLI is available | [platforms/snowflake/PLAYBOOK.md](platforms/snowflake/PLAYBOOK.md) |
| Spark (any: EMR, Dataproc, Kubernetes, Databricks classic, Glue, standalone) | User asks about a Spark job, application or event log; a slow or failing Spark run | [platforms/spark/PLAYBOOK.md](platforms/spark/PLAYBOOK.md) *(preview)* |
| Databricks billing | User asks about the Databricks bill; a Databricks MCP server or `databricks` CLI is available | *Planned.* Follow "Unsupported platforms" below. For one slow Spark job on Databricks, use the Spark playbook. |
| BigQuery | User says so; `bq` is available | *Planned.* Follow "Unsupported platforms" below |
| Anything else | — | Follow "Unsupported platforms" below |

If the platform is unclear, ask. Don't guess from a stray CLI on the path.

## The method: a funnel, not a dump

Each phase answers one question. What you find in a phase decides how deep you go in the next one. The playbook maps every phase to concrete queries. (The Spark playbook adapts these phases to one application at a time, and its own Phase 0 replaces the questions below.)

| Phase | Question | Output |
|---|---|---|
| 0. Preflight | Which platform and tooling? Are the credentials read-only? What's the price per unit, the currency and the lookback window? | Confirmed setup and stated assumptions |
| 1. Spend overview | Where does the money go by category (compute, serverless, storage, other)? Any spikes or trend changes? | Breakdown table and trend summary |
| 2. Compute resources | Which warehouses, clusters or reservations cost most? Are they idle, oversized or misconfigured? | Top drivers with config issues |
| 3. Workloads | Which queries, jobs or pipelines cost most, including cheap ones that run thousands of times? | Ranked workloads with attribution (user, tool, tag) |
| 4. Pipeline patterns | Is dbt, Spark or notebook code doing wasteful work (full rewrites, poor pruning)? | Pipeline-level findings |
| 5. Hidden costs | Which serverless, background and maintenance features cost more than they're worth? | Features whose cost exceeds their benefit |
| 6. Storage | Unused data, excess retention, duplicate copies | Storage findings |
| 7. Report | What should they fix first? | Report from `report-template.md` |

### Phase 0: preflight, asked once

Ask everything you need in **one** message, with a proposed default for each item, so the user can just say "go":

- **Price per unit** (e.g. $ per Snowflake credit) and currency. If they don't know, use the playbook's default, and label every dollar figure as based on an assumed rate.
- **Lookback window.** The default is 30 days. For "why did the bill jump?", compare the recent window with the one before it.
- **Scope.** The whole account, or specific warehouses, teams or projects?
- **Automation.** Does an automated cost tool or infrastructure-as-code (e.g. Terraform) manage compute settings? If so, fixes have to go through it.
- **One-offs in flight.** Any backfills, migrations or load tests running now? They look like waste but end on their own.
- Anything they already suspect. Check it, but don't let it narrow the search too early.

Then run the playbook's read-only check. If the credentials can modify anything, stop and follow safety.md §2.

### Phases 1–6: how to follow the money

- **Rank by money, always.** Within each phase, look at the items that make up roughly 80% of that phase's spend (normally no more than 5), plus anything growing fast. Mention the rest in one line.
- **Skip what doesn't matter, and say so.** If a category is under about 5% of total spend and isn't growing, note it and move on. Don't drill into it.
- **Look for volume as well as size.** A 2-second query that runs 40,000 times a month can cost more than the single worst query.
- **Connect the phases.** A warehouse that's expensive in Phase 2 should be explained by workloads in Phase 3/4, or by idle time. If the numbers don't reconcile, say so and work out why.
- **Every claim needs evidence.** As you go, keep a short evidence log (the query file, the key numbers, the date range) so each finding in the report can cite it.
- **Check against the pattern catalog.** The platform's `patterns.md` lists known waste patterns, each with symptoms, how to confirm it, the fix and a savings formula. Confirm a pattern before you report it. If a pattern merely looks plausible, report it as a "possible" item with low confidence, or not at all.
- **Know what normal looks like.** The playbook gives rules of thumb (e.g. idle share, spill rates). Use them as prompts to look closer, not as verdicts.

### "Why did our bill jump?"

Lead with the explanation, not the general audit:

1. Compare the two periods by category (Phase 1). Which category explains the increase?
2. Within that category, which resources explain it (Phase 2)? Then which workloads (Phase 3/4)?
3. Find the trigger: a new workload, a configuration change (check config/event history), data growth, a backfill or a one-off.
4. Put the change attribution first in the report ("Of the +$4,100, $3,300 came from X because Y on date Z"). Then add the usual findings.

## Working rules

- **Use the existing tooling** (MCP server or CLI) the playbook describes. Never ask the user to paste passwords or keys into the chat.
- **Fill in query placeholders** such as `$LOOKBACK_DAYS` with literal values before running. Don't use session variables or `SET`.
- **If a query fails** (missing view, privilege or edition), record it as a data gap, try the documented fallback, and continue. Note it in the report's run log. Never work around a privilege error by asking for a more powerful role.
- **Keep results small**: aggregate in SQL and keep `LIMIT`s. Don't pull raw history rows into the conversation.
- **Allow for data latency.** Usage views lag by hours. Say so when the most recent day looks low.
- **Keep the user informed**: one short line per phase saying what you found and where you're going next. Don't narrate every query.
- **Stop and ask** if you would need broader privileges, if the investigation itself is getting expensive (see the playbook's budget), or if a finding depends on business context you don't have (e.g. "is this table still needed?").

## Output

1. **Record the results as data.** Write them in the format in [report/findings-format.md](report/findings-format.md), saved as `costsleuth-findings-<platform>-<YYYY-MM-DD>.json` in the current directory. The content rules come from [report-template.md](report-template.md).
2. **Render the report:** `python3 <this folder>/report/render_report.py <json> --md <report>.md --html <report>.html`. That produces the Markdown report and a self-contained HTML report (charts, sortable tables, copy buttons; it makes no network requests). On request, add:
   - `--anonymize`: hashes all names, for sharing beyond the team;
   - `--summary-only`: a one-page version for managers;
   - `--compare <previous findings JSON>`: answers "did my fixes work?".
3. **If you can't run Python,** write the Markdown by hand from the template. If you can't write files at all, print it.
4. **Tell the user the file paths.** In chat, end with a 3–5 line summary: total spend, the estimated savings range, and the top 3 actions.
- Fixes are code blocks for the human to review and run, each with a rollback. Never run them yourself. Code that isn't SQL (PySpark, Scala, Spark config) goes in the fix's `code` field with its `lang`.

## Unsupported platforms (best effort)

For a platform without a playbook (Databricks billing and BigQuery until their modules ship; Redshift, Synapse and others):

1. Tell the user that coverage is best-effort and less tested.
2. Find the platform's own billing and usage sources in its official documentation (for example, Databricks `system.billing.usage`, BigQuery `INFORMATION_SCHEMA.JOBS` and the billing export) and map them to the phases above.
3. Apply safety.md, savings.md and the report template unchanged. Be extra explicit about assumptions, and read column names from the platform's docs before relying on them.
