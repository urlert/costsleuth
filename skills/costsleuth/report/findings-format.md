# Findings JSON (schema version 1)

The investigation's results, as data. [`render_report.py`](render_report.py) turns this file into the Markdown report and a self-contained HTML report. Keeping each run's JSON also lets you compare runs (`--compare`) and track whether fixes landed.

Write it as `costsleuth-findings-<platform>-<YYYY-MM-DD>.json`. Then render:

```bash
python3 <skill folder>/report/render_report.py costsleuth-findings-snowflake-2026-11-30.json \
    --md costsleuth-report-snowflake-2026-11-30.md --html costsleuth-report-snowflake-2026-11-30.html
# options: --anonymize [--mapping-out names.json]   --summary-only   --compare <previous findings JSON>
```

The renderer uses only the Python standard library. Without Python, write the Markdown by hand from [report-template.md](../report-template.md); the content rules are the same.

**Amounts:** spend amounts are for the investigation period, and savings are **per month**, both in `meta.currency`. Platform units (credits, DBUs, …) go in the `units` fields. Round savings as savings.md says.

## Top level

| Field | Required | Content |
|---|---|---|
| `schema_version` | yes | `1` |
| `meta` | yes | Context; see below |
| `summary` | yes | Executive summary; see below |
| `spend` | yes | Breakdown, top resources, optional daily series and tenants |
| `findings` | yes | List of findings (may be empty) |
| `looked_fine` | yes | List of strings |
| `caveats` | yes | List of strings |
| `method` | yes | `{ "queries_run": str, "tooling": str, "role": str }` |
| `run_log` | no | `[{ "part": "06 [A]", "issue": "...", "action": "..." }]`, with no data values |
| `identifiers` | for `--anonymize` | Every name in the report by kind: `{ "warehouse": [...], "database": [...], "schema": [...], "table": [...], "user": [...], "role": [...], "model": [...], "tenant": [...], "other": [...] }` |

## `meta`

| Field | Required | Example |
|---|---|---|
| `platform` | yes | `"Snowflake"` |
| `account` | yes | `"acme-analytics"` |
| `period` | yes | `{ "start": "2026-10-31", "end": "2026-11-29", "days": 30 }`. For one Spark run: `start` = `end` = the run date, and no `days` |
| `generated` | yes | `"2026-11-30"` |
| `currency` | yes | `"USD"` |
| `unit` | yes | `"credit"` |
| `unit_price` | yes | `2.60` |
| `unit_price_source` | yes | `"user"`, `"billing data"` or `"assumed"` |
| `storage_price_per_tb_month` | no | `23` |
| `storage_price_source` | no | `"assumed"` |
| `data_latency` | no | `"usage data lags by up to 8 hours; today is excluded"` |
| `investigation_cost` | no | `{ "units": 0.35, "minutes": 19 }` |
| `note` | no | Banner text shown at the top, e.g. `"Draft: rates not yet confirmed"` |
| `title` | no | Report title. Default: `"<platform> cost investigation: <account>"`. Spark: `"Spark job investigation: <app>"` |

## `summary`

| Field | Required | Content |
|---|---|---|
| `text` | yes | 3–5 sentences (see report-template.md §1) |
| `total_spend`, `previous_spend` | yes, no | Period totals |
| `savings_low`, `savings_high` | yes | **Overlap-adjusted** monthly totals |
| `overlap_note` | no | How overlapping findings were handled |
| `top_actions` | no | Up to 3 strings. Default: the top 3 findings |
| `time_saved` | no | `{ "low": 18, "high": 30, "unit": "min per run" }`, overlap-adjusted (Spark) |

## `spend`

| Field | Required | Content |
|---|---|---|
| `categories` | yes | `[{ "name", "amount", "units"?, "previous_amount"? }]`. The renderer computes shares. |
| `resources` | yes | Top ≤ 5–10: `[{ "name", "detail"?, "amount", "units"?, "previous_amount"?, "idle_share"?, "note"? }]` |
| `trend_note` | no | 1–3 sentences with dates |
| `daily` | no | `[{ "date": "2026-11-01", "values": { "<category name>": amount, ... } }]` for the stacked trend chart |
| `by_tenant` | no | `[{ "name", "compute"?, "storage"?, "share"? }]` plus `by_tenant_note` (how compute was attributed) |
| `by_tenant_compute_window`, `by_tenant_storage_window` | no | Data window of each column when they differ, e.g. `"last 3 days, ×10"` and `"30-day average"`. Shown in the column headers. |

## `findings[]`

| Field | Required | Content |
|---|---|---|
| `id` | yes | `"F1"`. The renderer re-orders by savings and keeps IDs as given, so number them in savings order. |
| `title` | yes | The problem, specifically: "BI_WH stays awake 22 h/day for a 5-min poller" |
| `pattern` | no | Pattern ID, e.g. `"SF1"` |
| `resources` | no | Names the finding is about (used by `--compare` to match runs) |
| `what`, `why` | yes | Short paragraphs. Inline `` `code` `` and `**bold**` are allowed. |
| `evidence` | yes | Text with the numbers; lines starting with `- ` become bullets |
| `evidence_table` | no | `{ "columns": [...], "rows": [[...], ...] }` |
| `queries` | yes | `["04 [B]", "02 [A]"]` |
| `window` | no | Data window behind the numbers when it isn't the report period, e.g. `"query history: last 3 days, scaled ×10; metering: 30 days"` (large-account mode) |
| `fix` | yes | `{ "summary": str, "sql"?: str, "code"?: str, "lang"?: str, "rollback"?: str, "privilege"?: str }`. Use `sql` for SQL, or `code` + `lang` (`python`, `scala`, `properties`, `json`, `hcl`, …) for anything else. |
| `time_saved` | no | `{ "low": n, "high": n, "unit": "min per run" }`: runtime saved, shown next to the money (Spark) |
| `savings` | yes | `{ "low": n, "high": n, "confidence": "High" \| "Medium" \| "Low", "formula": str, "assumptions"?: str }` |
| `risk`, `effort` | yes | `"Low"`, `"Medium"` or `"High"` |
| `risk_note` | no | Side effects, who to involve |
| `overlaps` | no | `["F6"]` |

## Minimal example

```json
{
  "schema_version": 1,
  "meta": { "platform": "Snowflake", "account": "acme", "period": { "start": "2026-10-31", "end": "2026-11-29", "days": 30 },
            "generated": "2026-11-30", "currency": "USD", "unit": "credit", "unit_price": 3.0, "unit_price_source": "assumed" },
  "summary": { "text": "…", "total_spend": 12000, "savings_low": 1500, "savings_high": 2200 },
  "spend": { "categories": [ { "name": "Compute: warehouses", "amount": 11000, "units": 3667 } ],
             "resources": [ { "name": "BI_WH", "detail": "Medium", "amount": 5100, "units": 1700, "idle_share": 0.65 } ] },
  "findings": [ { "id": "F1", "title": "…", "pattern": "SF1", "resources": ["BI_WH"], "what": "…", "why": "…",
                  "evidence": "…", "queries": ["04 [B]"],
                  "fix": { "summary": "Lower auto-suspend", "sql": "ALTER WAREHOUSE BI_WH SET AUTO_SUSPEND = 60;",
                           "rollback": "ALTER WAREHOUSE BI_WH SET AUTO_SUSPEND = 600;", "privilege": "MODIFY on BI_WH" },
                  "savings": { "low": 1500, "high": 2200, "confidence": "High", "formula": "…" },
                  "risk": "Low", "effort": "Low" } ],
  "looked_fine": ["…"], "caveats": ["…"],
  "method": { "queries_run": "00 [A–F], 01 [A–C], …", "tooling": "sfrun.py", "role": "COSTSLEUTH_RO" },
  "identifiers": { "warehouse": ["BI_WH"] }
}
```
