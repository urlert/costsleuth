# Spark playbook

**Status: preview.** This module investigates **one Spark application at a time** (or a folder of them) from its **event log**: where the time went, why, and what to change, with time saved per run and money per month. It works wherever Spark writes event logs, including EMR, Dataproc, Kubernetes, standalone clusters, Databricks classic compute and Glue. It doesn't cover Databricks serverless, which has no event logs.

Event logs record Spark's view only: executors, jobs, stages, tasks and SQL operators. They don't contain the bill. Money comes from a **price per executor core-hour** that you work out with the user (see "Price" below).

The funnel in SKILL.md still applies, adapted here. The usual question is "why is this job slow or expensive?", not "where does the account's money go?".

## The reader: `scripts/sparklog.py`

All evidence comes from `scripts/sparklog.py`, which uses only the standard library (Python 3.9+). It reads local files only: it never connects to a cluster, never submits or kills anything, and prints only compact, redacted records.

```bash
SL=<this folder>/scripts/sparklog.py
python3 $SL apps   <folder or .zip>             # which applications are here (ranked by core-hours)
python3 $SL summary <log> [--app ID] [--price-per-core-hour 0.06]
python3 $SL stages  <log> [--top 15] [--sort wall|task_time|spill|skew]
python3 $SL stage   <log> 12                    # one stage: task distribution, slowest tasks, failures, code
python3 $SL sql     <log> [--top 15]            # SQL executions by duration, with operator flags
python3 $SL sql     <log> 7                     # one SQL execution: operators and their metrics
python3 $SL checks  <log>                       # pattern checks SP1–SP10 (also included in summary)
```

- `<log>` can be a single event-log file (plain, `.gz` or `.zstd`), a rolling `eventlog_v2_*` folder, a Databricks cluster-log `eventlog` folder, or the `.zip` that the History Server's `/api/v1/applications/<app-id>/logs` endpoint returns.
- Output is one JSON object per command. Add `--format table` only when showing results to a human.
- Units are in the field names: `_s` seconds, `_mb`/`_gb` 10⁶/10⁹ bytes, `core_h` core-hours. `at_s` is seconds since the application started.
- `.zstd` logs (Spark 4's default) need Python 3.14+, `pip install zstandard`, or the `zstd` command. The error message says so.
- Speed: roughly 10–30 s per GB of uncompressed log. A 1 GB log is a large application with hundreds of thousands of tasks.

**Check thresholds** are flags with production-sized defaults: `--min-seconds 60`, `--skew-ratio 5`, `--min-spill-gb 1`, `--gc-share 0.15`, `--tiny-task-ms 100`, `--small-file-mb 32`, `--min-files 200`, `--min-scan-gb 10`, `--broadcast-mb 200`, `--utilization 0.5`, `--min-idle-core-h 1`. For a short job that the user still cares about (say a 5-minute job that runs every 10 minutes), lower `--min-seconds` and `--min-idle-core-h` and say so in the report's method section. A check is a **lead**, not a finding: confirm it with `patterns.md`.

### Read-only and privacy, Spark specifics

- **Never open an event log directly** (`cat`, `head`, `grep`, `jq`, a Python one-liner). Logs contain physical plans with literal filter values, the full Spark configuration (which can include credentials), and exception messages that quote data. `sparklog.py` prints only allowlisted fields: operator names, metrics, filter *column names* (never values), configs on an allowlist, and redacted one-line errors.
- Reading logs costs nothing on the platform. Getting them may involve the user's cloud CLI (`aws s3 cp`, `gcloud storage cp`, `databricks fs cp`) or the History Server's REST API. Use only read operations. setup.md lists them.
- Never submit, kill or restart a job or a cluster, and never change a cluster's configuration. Fixes are code and config for the user to apply.
- Keep logs in a temporary folder and suggest the user delete them when the investigation is over.

## Price

Executor time is what you can see, so price it per **core-hour**:

```
price_per_core_h = (instance price per hour + platform fee per hour) / vCPUs per instance
```

- **EMR on EC2:** EC2 price + EMR price for the instance type. On-demand or the user's discounted rate.
- **Dataproc:** Compute Engine price + the Dataproc fee per vCPU-hour.
- **Databricks classic:** VM price + DBUs per hour × $ per DBU, for the node type (from the user or `system.billing`, if they have it).
- **Kubernetes / self-managed:** the node price per vCPU-hour.
- **Glue:** $ per DPU-hour / 4 (a standard DPU has 4 vCPUs).

Ask the user. If they don't know, use $0.05 per core-hour (roughly an on-demand general-purpose cloud VM, with no platform fee) and label every money figure as **assumed**. `summary --price-per-core-hour` adds executor cost. The driver isn't included: add it separately if it's a dedicated node of the same size.

**On a fixed-size cluster, wall-clock time is money.** Every minute the application runs, every executor is billed, busy or not. So a fix that cuts 20 minutes from a run on 200 cores saves 20/60 × 200 = 67 core-hours per run, even if only one task was running.

## Phase 0: Preflight (one message)

Ask once, with defaults:

- **Which application?** An application ID, a job name, or "the nightly orders job". For "why was last night slow?", ask for the slow run's log *and* a normal run's.
- **Where are the event logs?** See setup.md. If event logging is off, the user has to turn it on and wait for the next run: say so and stop.
- **Runs per month** (to turn per-run savings into money) and the **runtime target** (SLA), if any.
- **Price per core-hour** (above), or "use the assumed default".
- **Where's the code?** A repository path lets you map stages to source lines and propose the exact change.
- **Who manages the cluster config?** Terraform, a job JSON, an orchestrator, a platform team. Config fixes go there.
- **Anything unusual about this run?** A backfill, a cluster outage, a data spike.

Then get the log onto local disk and run `apps` on it to confirm you have the right application (name, start time, duration, `finished: true`).

## Phase 1: Where did the time go? (`summary`)

Read these in order:

1. `time`: `duration_s`, `jobs_running_s`, `driver_only_s`. If `driver_only_share` is high, the executors waited on the driver (SP8). That's often the biggest finding, and it's invisible in the Spark UI's job list.
2. `utilization`: busy vs. allocated executor core-hours. Below 0.5 means paying for idle executors (SP9).
3. `top_stages`, `top_sql`, `top_jobs`: what dominates wall-clock time. Usually 1–3 items explain most of the run.
4. `work`: failed tasks, stage retries, spill, GC share, shuffle volume.
5. `checks`: the leads to confirm.
6. `notes`: an unfinished app, truncated logs, local mode. Carry them into the report's caveats.

Tell the user in one line where the time went ("62% of the run is one join stage; 25% is the driver between jobs").

## Phase 2: Drill into the critical path (`stage`, `sql`)

For each of the top 1–3 stages by wall time:

- `stage <id>`: the task-duration distribution against the data per task. A slowest task far above p95 with far more data means **skew** (SP1). A slowest task with the same data as the others means a **straggler** (bad node, GC, spill, speculation). Look at `spill_disk_mb` and `gc_s`, `failures`, `locality` (many `ANY` tasks mean data travels), and `code`.
- `sql <id>` for the SQL execution the stage belongs to (`sql` field): its operators with row counts and sizes, joins and their strategy, scans with files, bytes, partitions read and filter columns, Python UDF operators, and writes with file counts.

Compare `tasks` with `cores`: far more tasks than cores, each tiny, is overhead (SP3). Fewer tasks than cores leaves cores idle (SP3).

## Phase 3: Map it to the code

This is where an agent beats a dashboard. Find the code that produced the slow stage:

- **Stage names and `code` frames** give `file:line` for Scala/Java and for PySpark DataFrame actions (`collect at …/jobs/orders.py:88`). Writes from PySpark often show `NativeMethodAccessorImpl.java:0`; use the job description or the SQL execution's tables and operators instead.
- **Job descriptions** (`description`) come from `setJobDescription(...)` or the SQL text (redacted). Recommend that the team label their steps; it makes every later investigation faster.
- **Scans** name the table or path (`Scan parquet db.orders`, `location`): search the repository for it.
- Read the surrounding code before proposing a change. Make sure you understand what the step is for. A "redundant" `collect()` may feed a check that matters.

## Phase 4: Confirm patterns

Go through `checks` and `patterns.md`. For each lead: confirm it with the evidence listed under "How to confirm", estimate time and money with the formulas there and in savings.md, and drop it if it doesn't hold. Many small apps legitimately have a startup gap before their first job; that's not a finding unless it's large compared with the work.

## Phase 5: Report

Write the findings JSON (`report/findings-format.md`) with these Spark conventions:

- `meta.platform` = `"Spark"`; `meta.title` = `"Spark job investigation: <app name>"`; `meta.account` = the app name or cluster.
- `meta.unit` = `"core-hour"`; `meta.unit_price` = price per core-hour; `meta.period` = the run's date (`start` = `end`; leave out `days` for a single run).
- `summary.total_spend` = the cost of the analyzed run(s): `allocated_core_h × price` (+ driver). Savings are **per month**: per-run savings × runs per month (say the runs per month in `formula`).
- `summary.time_saved` and each finding's `time_saved`: `{ "low": 18, "high": 30, "unit": "min per run" }`.
- `spend.categories`: executors running tasks vs. executors idle (+ driver, if known). `spend.resources`: the top SQL executions or jobs with their core-hour cost.
- `queries` lists the reader commands behind each finding, e.g. `["sparklog stage 14", "sparklog sql 6"]`.
- `fix`: put code or config in `code` and its language in `lang` (`python`, `scala`, `sql`, `properties`, `json`, `hcl`). `rollback` is the previous value or "revert the commit".
- `identifiers`: app names, table names, paths and job names, for `--anonymize`.

Then render it with `report/render_report.py` as SKILL.md describes.

## Several applications

- `apps <folder>` ranks applications by allocated core-hours. Investigate the top few with `summary`, then go deeper only where a check fires.
- **"Why was this run slower than usual?"** Run `summary` on both runs and compare `time`, `work` (input and shuffle volumes), and `top_stages` stage by stage (match on `name` and `operators`). More data and the same shape means growth. The same data with one stage much slower means skew, spill, a node problem or a config change (compare `config`).

## Rules of thumb: where to look closer

| Signal | Look closer when |
|---|---|
| `driver_only_share` | above 0.2 and more than a minute |
| `utilization` | below 0.5 on a run over an hour of executor time |
| Stage `skew` | above 5 with a slowest task over a minute |
| `spill_disk_gb` | above about 1 GB per stage, or above the stage's shuffle read |
| `gc_share` | above 0.15 on a stage longer than a minute |
| Median task | under 100 ms with tasks ≫ cores, or one task per stage on a big input |
| Files read or written | average under 32 MB with hundreds of files |
| Join | any nested-loop or cartesian join; a sort-merge join with a side under about 200 MB |
| Failed tasks | any recurring failures; any executor lost for memory |

## Errors and fallbacks

| Problem | What to do |
|---|---|
| `uses Spark's lz4/snappy framing` | Spark 3.0/3.1 with compression on, or a custom codec. Ask for a log written with `spark.eventLog.compression.codec=zstd` (the default since 3.2), or uncompressed. |
| `zstd-compressed` | Python 3.14+, `pip install zstandard`, or install the `zstd` command. |
| `holds N event logs` | Run `apps` on it, then pass `--app <id>`. |
| No application-end event | The run was still going, crashed, or the log was cut. Times run to the last event; say so. |
| No executor events | Utilization and cost are unknown. Report time only. |
| Databricks serverless | No event logs. Out of scope: say so. |
| A log of many GB | Fine, but slow. Run `summary` once and reuse its output; don't re-run it for each question. |
