# Contributing to costsleuth

Thanks for helping. The most valuable contributions are **waste patterns you've seen in real accounts**, **queries that confirm them cheaply**, and **new platform modules**.

## Ground rules

- **Read-only, always.** Nothing in this repo may instruct the agent to run a statement that changes state. Fixes are code for the human to run. See [`skills/costsleuth/safety.md`](skills/costsleuth/safety.md).
- **Evidence over opinion.** Every pattern needs a way to *confirm* it with data, not just symptoms.
- **Cheap to run.** Queries must be time-bounded, aggregated and limited.
- **Verify against current docs.** View, table and column names change. Link the doc page you checked in your PR description.
- **No customer data.** Examples and test fixtures must be synthetic or fully anonymized.

## Repo layout

```
skills/costsleuth/
├── SKILL.md               # core method + routing (platform-agnostic; keep it short)
├── safety.md              # read-only rules
├── savings.md             # estimation rules and formulas
├── report-template.md     # final report structure
└── platforms/<platform>/
    ├── PLAYBOOK.md        # phases → concrete queries, thresholds, decision rules
    ├── patterns.md        # waste-pattern catalog
    ├── setup.md           # least-privilege access setup
    └── queries/*.sql      # numbered, read-only queries
tests/<platform>/          # scripts that create known waste in a trial account
examples/                  # sample reports
```

Skill files reference each other with relative paths. Keep everything the skill needs inside `skills/costsleuth/`.

## Adding a waste pattern

1. Add it to `platforms/<platform>/patterns.md` with the next ID (e.g. `SF16`), using this structure:

   ```markdown
   ## SF16. <Name>

   **Symptoms:** what you'd notice in the overview or drill-down.
   **How to confirm:** which query (file + part) and what threshold or shape confirms it.
   **Fix:** exact SQL/config for the human, including the rollback.
   **Savings formula:** referencing savings.md; state the inputs and their sources.
   **Watch out for:** false positives and side effects.
   ```
2. If confirming it needs a new query, add one (below) and reference it from the pattern and from the right phase in `PLAYBOOK.md`.
3. If you can, add a scenario to `tests/<platform>/` that produces the pattern on purpose.

## Adding a query

Queries live in `platforms/<platform>/queries/NN_name.sql`. Every file starts with a header:

```sql
-- costsleuth · snowflake · 04_idle_time.sql
-- Purpose : What question this answers.
-- Phase   : 2 (Compute resources). Patterns: SF1, SF4
-- Views   : SNOWFLAKE.ACCOUNT_USAGE.WAREHOUSE_METERING_HISTORY (latency up to 3 h)
-- Params  : $LOOKBACK_DAYS (integer days, default 30)
-- Output  : one row per warehouse: warehouse_name, credits_compute, idle_credits, ...
-- Notes   : Caveats, fallbacks, edition requirements.
```

Conventions:
- **One question per file.** Related statements in the same file are labeled `-- [A] …`, `-- [B] …` and each ends with `;`. A fallback variant of a part gets a digit: `-- [B2] …`. The runner addresses parts as `05A`, `09B2`.
- **Placeholders** are `$UPPER_SNAKE` (e.g. `$LOOKBACK_DAYS`, `$WAREHOUSE_NAME`). The runner or the agent replaces them with literals. A human can run the same file in a worksheet after `SET LOOKBACK_DAYS = 30;`. New placeholders need a row in the playbook's placeholder table and a sample value in `tests/snowflake/test_sfrun.py`.
- **Scale.** Anything that reads `QUERY_HISTORY` uses `$QH_DAYS` (and `$QH_FILTER` when it's heavy). Don't read `query_text` across the whole window: aggregate without it, then sample the text from the last day or fetch it by query ID.
- **Fully qualified view names** (`SNOWFLAKE.ACCOUNT_USAGE.QUERY_HISTORY`).
- **Return platform units** (credits, DBUs, bytes). The agent converts to currency.
- **Time-bound** every history view; aggregate; `LIMIT` ≤ 100 rows.
- **Redact query text** in SQL with the platform's redaction expression (see the playbook), applied *after* ranking/limiting.
- **No `SELECT *`** on history views.

## Adding a platform

1. Create `skills/costsleuth/platforms/<name>/` with the four parts: `PLAYBOOK.md`, `patterns.md`, `setup.md`, and `queries/` (or, for log-based platforms like Spark, a reader in `scripts/`).
2. Map every phase of the core method (SKILL.md) to concrete sources in `PLAYBOOK.md`, including the preflight read-only check, the cheapest compute to use, and the default unit price to assume.
3. Add one row to the routing table in `SKILL.md`.
4. Add a `tests/<name>/` seed script and expected findings, and an anonymized example report.

## Testing changes

1. Run the offline checks (no Snowflake account needed):
   ```bash
   python3 -m unittest discover -s tests/snowflake        # runner, allowlist, every query part
   python3 -m unittest discover -s tests/report           # report renderer (HTML stays self-contained, anonymize)
   python3 -m unittest discover -s tests/spark            # Spark event-log reader: formats, checks, redaction
   pip install -r requirements-dev.txt                    # sqlglot, for the lint
   python3 tests/snowflake/lint_queries.py                 # parse, verified columns, time bounds
   claude plugin validate . --strict                       # packaging
   ```
2. Try the skill locally without installing:
   ```bash
   claude --plugin-dir .
   # then: "Investigate my Snowflake costs for the last 30 days"
   ```
3. For query or pattern changes, run against a real account (read-only), or a trial account seeded with [`tests/snowflake/`](tests/snowflake/). Check that the expected findings appear, and nothing that shouldn't.
4. For Spark pattern changes, add the inefficiency to [`tests/spark/seed_jobs.py`](tests/spark/seed_jobs.py), regenerate the fixtures with real Spark (see [`tests/spark/README.md`](tests/spark/README.md)), and add assertions. Keep the planted literals: the redaction test depends on them.

## Pull request checklist

- [ ] No statement in the skill can modify state; fixes include rollbacks
- [ ] New/changed queries have the header, are time-bounded and limited, and were run successfully (say against what edition)
- [ ] Doc links for any view/column names you relied on
- [ ] Unit tests and `lint_queries.py` pass; any new column has been verified in the docs and added to its list
- [ ] `claude plugin validate . --strict` passes
- [ ] SKILL.md stays short; details live in platform files
