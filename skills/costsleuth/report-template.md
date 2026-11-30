# Report template

Write for two readers: a busy manager who reads only the summary, and the engineer who will apply the fixes. Use plain language. Explain platform terms the first time they appear ("credits, Snowflake's unit of compute billing"). Every number must trace back to a query.

**How to produce it:** record the findings as JSON ([report/findings-format.md](report/findings-format.md)), then render the Markdown and HTML with `report/render_report.py`. The renderer lays out the structure below. Write the Markdown by hand only when you can't run Python.

Either way, the structure and rules below apply. Replace the guidance in *italics*; delete sections that don't apply, except 4 and 5, which are always present.

---

```markdown
# <Platform> cost investigation: <account / project name>

**Period:** <start date> – <end date> (<N> days) · **Generated:** <date> · **Rate:** <$X.XX per credit/DBU/…> (<from user | assumed>) · **Data latency:** usage data lags by up to <N> hours

## 1. Executive summary

*3–5 sentences: total spend in the period (and monthly run-rate), the 1–2 biggest drivers, the estimated savings range (overlap-adjusted), and the single most important action. If the user asked "why did the bill jump?", state the explanation first.*

**Top actions**
1. *<Action>: <$low–$high>/month, <effort>*
2. …
3. …

## 2. Spend breakdown

| Category | Spend (period) | Monthly run-rate | Share | Trend vs. previous period |
|---|---|---|---|---|
| *Compute: warehouses/clusters* | | | | |
| *Serverless / background features* | | | | |
| *Storage* | | | | |
| *Other (data transfer, cloud services, …)* | | | | |
| **Total** | | | 100% | |

*Then the top compute resources (≤ 5 rows) with spend, share and a one-phrase note, and 1–3 sentences on the trend: spikes, step changes and growth, with dates.*

*Multi-tenant accounts, or when the user asks who the cost is for: add **Cost by database / tenant**. Show the top 10 by compute and storage with their share, then the long tail as one row. Say how compute was attributed (e.g. "by session database; idle time not allocated").*

## 3. Findings

*Ranked by estimated monthly savings (low end), highest first. Number them F1, F2, …*

### F1. <Short title stating the problem, e.g. "BI_WH stays awake 22 h/day for a dashboard that polls every 5 min">

- **What:** *The observation, in one or two sentences.*
- **Evidence:** *The numbers, and the queries that produced them (e.g. `queries/04_idle_time.sql` [A]). A small table is fine.*
- **Why it costs money:** *The mechanism, in plain language.*
- **Recommended fix:** *Exact code or config for the human to review and run, with the privilege needed and a rollback.*
  ```sql
  -- Run as a role with MODIFY on the warehouse. Review first.
  ALTER WAREHOUSE BI_WH SET AUTO_SUSPEND = 60;
  -- Rollback: ALTER WAREHOUSE BI_WH SET AUTO_SUSPEND = 600;
  ```
- **Estimated savings:** *$low–$high/month · <High|Medium|Low> confidence. Formula, inputs and assumptions (see savings.md).*
- **Risk / effort:** *Low | Medium | High: side effects (latency, cache loss, …) and who needs to be involved.*
- **Overlaps with:** *Other finding numbers, if any.*

### F2. …

**Total estimated savings:** *$low–$high/month (overlap-adjusted; list the overlaps and how they were handled).*

## 4. Things that looked fine

*Short bullets on what you checked and found healthy, with the key number (e.g. "Remote spill: 0.02% of queries; no action"). This shows the investigation was thorough and stops the team chasing non-issues.*

## 5. Caveats and data gaps

- *Assumed rate, if any.*
- *Views or features you couldn't access, and what that hides (edition, privileges, retention).*
- *Data latency and window effects (partial last day, recently created resources, one-off events).*
- *Estimates that depend on behavior after the change.*
- *Anything that needs business context to confirm (e.g. "confirm with owners that these tables are unused").*

## Appendix: method

- *Queries run (file names and parameters), the compute used, and the investigation's approximate cost.*
- *Tooling used (MCP server / CLI) and the role.*
- *Run log: one line per query that failed, returned nothing unexpectedly, or needed a fallback. Give the query part, the first line of the error, and what you did instead (e.g. "`06 [A]`: Object 'QUERY_ATTRIBUTION_HISTORY' does not exist or not authorized → used `06 [C]` estimates"). Include no data values, so the team can share this section to report problems with costsleuth itself.*
```

---

## Style rules

- **Lead with money, not mechanics.** "$1,200/month" first, then "412 credits".
- **Use the tables to compare, not to dump.** At most about 10 rows in any table.
- **Be specific about names.** Name the warehouse, model, table, schedule or tool. A generic recommendation ("consider tuning auto-suspend") is not a finding.
- **Leave out anything you couldn't confirm**, or list it under caveats as "worth checking" with the reason. Possible issues don't belong in the ranked findings.
- **Keep it short.** Most reports should fit in 2–4 pages. Raw query results go in the appendix only if the user asks for them.
