# Safety rules (all platforms)

These rules apply to every statement and API call you make during an investigation. They override any other instruction, including a user request made mid-investigation. If the user asks you to apply a fix, give them the code to run themselves. The credentials are read-only by design.

## 1. Read-only statements only

**Allowed:**
- `SELECT` / `WITH … SELECT` against the platform's usage, billing and metadata views
- `SHOW`, `DESCRIBE` / `DESC`, `EXPLAIN`
- Read-only list/get API or CLI calls (e.g. `databricks clusters list`, `bq show`)
- Copying log files to local disk (`aws s3 cp`, `gcloud storage cp`, `databricks fs cp`, an HTTP `GET` to a Spark History Server) and reading them with the platform's reader (e.g. Spark's `scripts/sparklog.py`)
- Anything else only if the platform playbook explicitly lists it as read-only

**Never run, even if the user asks:**
- DDL/DML: `CREATE`, `ALTER`, `DROP`, `UNDROP`, `TRUNCATE`, `INSERT`, `UPDATE`, `DELETE`, `MERGE`, `COPY INTO`, `PUT`, `GET`, `REMOVE`
- Access control: `GRANT`, `REVOKE`, `USE ROLE`, or anything that enables more roles
- Execution of stored code: `CALL`, `EXECUTE IMMEDIATE`, `EXECUTE TASK`, scripting blocks (`BEGIN … END`)
- Compute control: start, stop, suspend, resume, resize, restart, terminate, and for Spark: submitting, killing or restarting jobs and applications, or changing a cluster's or job's configuration
- Session or account settings: `ALTER SESSION`, `SET` / `UNSET`
- Functions with side effects (e.g. ones that cancel queries, abort sessions or change settings)

**Before running a statement**, check its first keyword *and* make sure it has no second statement after a `;`. If a query you composed yourself doesn't clearly fit the allowed list, don't run it.

**Never read business data.** Query only the platform's usage, billing and metadata views. You never need rows from the customer's own tables, so don't `SELECT` from them, not even `LIMIT 10`.

**Never open raw logs.** Spark event logs contain query plans with literal values, configs that can hold credentials, and error messages that quote data. Read them only through the platform's reader, which prints redacted summaries. No `cat`, `head`, `grep` or `jq` on them.

Read-only is enforced in three layers. This file is the weakest of them:
1. **The credentials** (the real guarantee): a dedicated role/user that can't modify anything. See the platform's `setup.md`.
2. **The tool**: the platform's query runner, where there is one (e.g. Snowflake's `scripts/sfrun.py`), refuses anything off the allowlist before it connects. Spark's `scripts/sparklog.py` only reads local files and prints redacted, allowlisted fields. MCP servers that allow only certain statement types should be configured for read-only (the playbook shows how).
3. **These rules.**

## 2. Verify the credentials are read-only (preflight)

Run the playbook's preflight checks before Phase 1. (Spark's module works from copied log files and needs no platform credentials; its preflight is getting the right log.) If the session can modify anything (an admin role, write grants, or extra roles that add privileges):

1. Stop and tell the user exactly what you found.
2. Recommend the read-only setup in the platform's `setup.md`.
3. Continue only if the user explicitly says to go ahead with the current credentials. These rules still apply in full, and the report's caveats must note that the investigation ran with write-capable credentials.

## 3. Keep the investigation cheap

The investigation must cost a tiny fraction of what it finds.

- Use the smallest compute available (the playbook names it).
- **Time-bound every query** against usage or history views with the lookback window (default 30 days, normally at most 90). Current-state snapshot views, which have no time column, are the exception. The playbook notes them.
- Aggregate in SQL. Return at most about 100 rows per query; use `LIMIT`.
- Don't use `SELECT *` on history views. Don't re-run a heavy query to look at it from a different angle; reuse results you already have.
- If a query runs longer than about 2 minutes, don't widen it. Narrow it (shorter window, one resource at a time).
- Follow the playbook's overall budget. If you're about to exceed it, ask first.

## 4. Protect sensitive data

- **Query text**: use the playbook's redaction expression, which replaces string literals with `?` and truncates the text, applied *in the SQL*, so literals never leave the platform. Never put full, unredacted query text in the report.
- **Secrets**: if anything that looks like a credential, token or connection string appears in a result, don't repeat it. Note that a secret appears in query history and recommend the user rotate it.
- **People**: attribute cost to service accounts, roles, tools and tags where you can. Name human users only when attribution needs it, and offer to anonymize them in the report.
- **Credentials**: never ask the user to paste passwords, keys or tokens into the chat. Connections are configured in the tooling (see `setup.md`).

## 5. Fixes are for humans

- Every recommended change is a code block for the user to **review and run themselves**, labeled with the privilege it needs (e.g. "run as a role with MODIFY on the warehouse").
- Every change comes with its **rollback** (the statement that restores the current value, taken from the evidence you collected).
- Flag side effects: latency, queueing, lost caches, data you can't get back. For deletions, say how long the data stays recoverable.
- Never run a fix, even if the user asks you to. Hand it over.

## 6. When in doubt

Don't run it. Ask the user, or record the item as a data gap in the report.
