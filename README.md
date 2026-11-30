# costsleuth

**Open-source AI skills for investigating data platform costs and slow jobs.** Find where the money (and the time) goes, why, and how much you could save.

costsleuth is an [Agent Skill](https://agentskills.io): a packaged method that teaches an AI agent (Claude Code, Claude Desktop, Codex, Cursor, Copilot, Devin, …) to investigate your data platform's bill, or a slow Spark job, the way a senior data engineer would. It produces a short, prioritized report with evidence, exact fixes and estimated savings.

```text
> Investigate my Snowflake costs for the last 30 days.
> Why did our Snowflake bill jump last month?
> Which dbt models cost the most, and which should be incremental?
> Why did last night's Spark job take 3 hours? Here's the event log.
```

**Read-only by design.** costsleuth only reads usage and metadata views through a dedicated least-privilege role, or, for Spark, event-log files you copy locally. It never changes anything. Every fix is code for you to review and run.

**Status:** v0.5 preview.
- **Snowflake** is supported. The queries are checked against current Snowflake documentation, linted and tested offline, and have had a first run on a large production account ([feedback](https://github.com/urlert/costsleuth/issues/1)). More live validation is in progress ([test kit](tests/snowflake/)).
- **Spark** is new and basic. Its event-log reader is tested on real Spark 3.5 and 4.3 logs from deliberately inefficient local jobs ([test kit](tests/spark/)), but not yet on a production cluster.

Please [open an issue](https://github.com/urlert/costsleuth/issues) when something doesn't work on your account or job.

## What it finds

The agent follows the money from the bill down to specific warehouses, workloads and settings, in phases:

| Phase | Question |
|---|---|
| Spend overview | Where does the money go: compute, serverless features, storage, cloud services? What changed? |
| Compute | Which warehouses cost most? Are they idle, oversized or misconfigured? |
| Workloads | Which queries and tools cost most, including cheap queries that run 40,000 times? |
| Pipelines | Are dbt models fully rebuilt when they could be incremental? Is pruning poor? |
| Hidden costs | Auto-clustering, search optimization, materialized views, tasks, Snowpipe, cloud services |
| Storage | Unused tables, write-only pipelines, Time Travel and Fail-safe churn |

The Snowflake module checks [20 waste patterns](skills/costsleuth/platforms/snowflake/patterns.md), including:
- warehouses kept awake by BI tools polling them;
- auto-suspend simulated against your real query arrival times;
- dbt `table` models rebuilt every hour;
- auto-clustering on tables nobody filters by;
- permanent staging tables paying for Fail-safe on every rebuild;
- jobs that time out every day after running for an hour.

For **Spark**, the agent reads an application's event log and finds where its time went. It checks [10 patterns](skills/costsleuth/platforms/spark/patterns.md): skew, spill, too many or too few tasks, small files, full scans, join strategy, Python UDFs, time with executors waiting on the driver, idle executors, and failures. Then it maps the slow stage to the line of code behind it. It works with Spark on EMR, Dataproc, Kubernetes, Glue, standalone and Databricks classic compute.

Each finding comes with the query or log evidence that proves it, the fix with a rollback, and a savings **range** with stated assumptions (for Spark, also the time saved per run).

You get the report as **Markdown** and as **one self-contained HTML file**. The HTML has charts, sortable tables, collapsible evidence, copy buttons on fixes, and a one-page summary view. It makes no network requests, so opening it can't leak data. Both are rendered from a findings JSON that you can keep. The renderer can also:
- **anonymize** names for wider sharing;
- **compare two runs** to see which fixes landed.

See the [example report](examples/snowflake-sample-report.md). Download [the HTML version](examples/snowflake-sample-report.html) and open it locally.

## Platforms

| Platform | Status |
|---|---|
| Snowflake | ✅ v0.4 |
| Spark (one application at a time, from its event log) | 🧪 v0.5 preview |
| Databricks billing | Planned (Spark jobs on Databricks classic compute: use the Spark module) |
| BigQuery | Planned |
| Others | Best effort: the agent applies the same method using the platform's docs |

## Quick start

### 1. Give the agent read-only access

**Spark:** copy the application's event log to your machine ([Spark setup](skills/costsleuth/platforms/spark/setup.md) shows where it is on each platform). Nothing else is needed.

**Snowflake:** follow **[Snowflake setup](skills/costsleuth/platforms/snowflake/setup.md)** (about 10 minutes, as `ACCOUNTADMIN`). It creates:
- a read-only role;
- an X-Small warehouse capped by a resource monitor;
- a key-pair service user;
- a [Snowflake CLI](https://docs.snowflake.com/en/developer-guide/snowflake-cli/) connection or a Snowflake-managed MCP server.

### 2. Install the skill

**Claude Code** (as a plugin):
```text
/plugin marketplace add urlert/costsleuth
/plugin install costsleuth@costsleuth
```

**Claude Desktop / claude.ai:** zip the skill folder (`cd skills && zip -r costsleuth.zip costsleuth`), then go to Customize → Skills → **+** → Create skill → Upload a skill. Code execution must be enabled. For data access, use the managed MCP server option in the setup guide.

**Codex, Cursor, GitHub Copilot, Gemini CLI, Devin and other Agent Skills clients:** copy the skill folder to the shared location they all read:
```bash
git clone https://github.com/urlert/costsleuth.git
mkdir -p .agents/skills && cp -R costsleuth/skills/costsleuth .agents/skills/
```
(Claude Code also reads `.claude/skills/` and `~/.claude/skills/`.) Outside Claude Code, support is untested so far.

**Updating:** run `claude plugin update costsleuth@costsleuth` (Claude Code) or `devin plugins update costsleuth` (Devin CLI), or pull the repo again for copied folders. Then **start a new agent session**: one that's already running can keep using the old version.

### 3. Ask

> Investigate my Snowflake costs for the last 30 days. Our rate is $2.60 per credit.

> Why is our nightly Spark job slow? The event log is in ./logs/application_1764_0042, and the code is in this repo.

The agent asks for anything missing (rate, window, scope), checks the credentials really are read-only, then works through the phases. It saves the report as `costsleuth-report-snowflake-<date>.md`.

For Spark, the skill includes an **event-log reader** (`platforms/spark/scripts/sparklog.py`, standard library only). It prints compact, redacted summaries, never raw plans or configs.

For Snowflake, it includes a small **query runner** (`scripts/sfrun.py`, which needs `pip install snowflake-connector-python`). It runs a phase's queries in one session, so SSO users log in once per batch, not once per query. It also enforces the read-only allowlist in code. Without it, the agent falls back to the Snowflake CLI or an MCP server.

Tip: in Claude Code, allow `Bash(python3 *sfrun.py:*)` (or `Bash(snow sql:*)`) so you aren't asked to approve each batch. The read-only role is what keeps that safe.

## Safety, privacy and cost

- **Read-only in three layers:**
  - a role that can't write anything;
  - for MCP, a SQL tool in read-only mode;
  - skill rules that allow only `SELECT`/`SHOW`/`DESCRIBE`.

  Preflight stops if the session holds admin or write privileges, including Snowflake's default secondary roles.
- **What the model sees:** aggregated usage numbers and the names of warehouses, tables, users and dbt models. Query text appears only as samples with string literals replaced by `?` and truncated to 300 characters. **No rows from your business tables.**
- **What it costs:** a typical investigation runs 20–40 queries on an X-Small warehouse, usually under 1 credit. The setup caps it with a resource monitor.
- **Spark:** the agent never touches the cluster. It reads event-log files you copied, through a reader that prints operator names, metrics, filter *column names* and allowlisted configs only. It never prints plan text, literal values, exception details or other configs. Reading a log costs nothing on the platform.

## Repository layout

```text
skills/costsleuth/
├── SKILL.md                 # core method + platform routing
├── safety.md                # read-only rules
├── savings.md               # how savings are estimated
├── report-template.md       # report structure
├── report/                  # findings JSON format + renderer (Markdown and self-contained HTML)
└── platforms/snowflake/
    ├── PLAYBOOK.md          # phases → queries, thresholds, fallbacks, large-account mode
    ├── patterns.md          # waste-pattern catalog (SF1–SF20)
    ├── setup.md             # read-only access setup
    ├── queries/             # 14 read-only SQL files
    └── scripts/sfrun.py     # query runner: one session per batch, read-only allowlist in code
└── platforms/spark/
    ├── PLAYBOOK.md          # one application: where the time went, drill-down, mapping to code
    ├── patterns.md          # inefficiency patterns (SP1–SP10)
    ├── setup.md             # where event logs are on each platform; read-only access
    └── scripts/sparklog.py  # event-log reader: local files only, redacted output, pattern checks
tests/snowflake/             # offline tests and lint; real-account checklist; trial-account waste kit
tests/spark/                 # reader tests on real Spark 3.5/4.3 logs; the inefficient jobs that made them
tests/report/                # renderer tests
examples/                    # sample findings JSON and the Markdown/HTML reports rendered from it
```

## Roadmap

- **Spark:** read straight from a History Server's REST API; compare runs of the same job over time; more patterns (caching, recomputation, Delta/Iceberg layout, streaming)
- **Databricks:** system billing tables, job vs. all-purpose clusters, auto-termination, Photon/serverless fit, full overwrites vs. MERGE
- **BigQuery:** on-demand vs. reservations, unpartitioned scans, logical vs. physical storage billing
- Later: point at the exact dbt model file and draft the fix; a cross-platform view

## Contributing

Real-world waste patterns are the most valuable contribution. See [CONTRIBUTING.md](CONTRIBUTING.md) for how to add a pattern, a query or a platform.

## License

[Apache-2.0](LICENSE) © URLert LLC
