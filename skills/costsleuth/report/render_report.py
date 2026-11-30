#!/usr/bin/env python3
"""Render a costsleuth findings JSON into a Markdown report and a self-contained HTML report.

    python3 render_report.py findings.json --md report.md --html report.html
    python3 render_report.py findings.json --html report.html --anonymize --mapping-out names.json
    python3 render_report.py findings.json --html summary.html --summary-only
    python3 render_report.py findings.json --md report.md --compare previous-findings.json

The HTML is one file with inline CSS, JS and SVG charts, and a Content-Security-Policy that blocks
every network request, so opening it can't leak data. Standard library only. The format is
described in findings-format.md.
"""
from __future__ import annotations

import argparse
import copy
import hashlib
import html
import json
import pathlib
import re
import secrets
import sys

SCHEMA_VERSION = 1
SYMBOLS = {"USD": "$", "EUR": "€", "GBP": "£", "CAD": "CA$", "AUD": "A$", "ILS": "₪", "JPY": "¥", "INR": "₹"}
ID_PREFIX = {"account": "ACCOUNT", "warehouse": "WH", "database": "DB", "schema": "SCHEMA", "table": "TABLE",
             "user": "USER", "role": "ROLE", "model": "MODEL", "tenant": "TENANT", "other": "NAME"}
PALETTE = ["#4C78A8", "#F58518", "#54A24B", "#B279A2", "#9D755D", "#E45756", "#72B7B2", "#EECA3B"]
CONF_COLOR = {"High": "#2E7D32", "Medium": "#B26A00", "Low": "#8A8A8A"}


# ----------------------------------------------------------------------------------- input
def validate(doc: dict) -> list[str]:
    errs = []
    if doc.get("schema_version") != SCHEMA_VERSION:
        errs.append(f"schema_version must be {SCHEMA_VERSION}")
    for path in ["meta.platform", "meta.account", "meta.period.start", "meta.period.end", "meta.generated",
                 "meta.currency", "meta.unit", "meta.unit_price", "meta.unit_price_source", "summary.text",
                 "summary.total_spend", "summary.savings_low", "summary.savings_high", "spend.categories",
                 "spend.resources", "findings", "looked_fine", "caveats", "method"]:
        node = doc
        for key in path.split("."):
            node = node.get(key) if isinstance(node, dict) else None
        if node is None:
            errs.append(f"missing {path}")
    for i, f in enumerate(doc.get("findings") or []):
        for key in ["id", "title", "what", "why", "evidence", "queries", "fix", "savings", "risk", "effort"]:
            if key not in f:
                errs.append(f"findings[{i}] missing {key}")
        s = f.get("savings") or {}
        for key in ["low", "high", "confidence", "formula"]:
            if key not in s:
                errs.append(f"findings[{i}].savings missing {key}")
        if s.get("confidence") not in (None, "High", "Medium", "Low"):
            errs.append(f"findings[{i}].savings.confidence must be High, Medium or Low")
        if isinstance(s.get("low"), (int, float)) and isinstance(s.get("high"), (int, float)) and s["low"] > s["high"]:
            errs.append(f"findings[{i}].savings.low is greater than high")
        t = f.get("time_saved")
        if t is not None and not (isinstance(t, dict) and isinstance(t.get("low"), (int, float))
                                  and isinstance(t.get("high"), (int, float)) and t["low"] <= t["high"]):
            errs.append(f"findings[{i}].time_saved must be {{low, high, unit}} with low <= high")
    return errs


def ordered_findings(doc: dict) -> list[dict]:
    return sorted(doc.get("findings") or [], key=lambda f: (-f["savings"]["low"], -f["savings"]["high"]))


# ------------------------------------------------------------------------------ anonymize
def make_scrubber(doc: dict, salt: str):
    """Build a function that replaces every listed identifier (and the account) with a stable token."""
    names: list[tuple[str, str]] = [("account", doc["meta"]["account"])]
    for kind, values in (doc.get("identifiers") or {}).items():
        names += [(kind, v) for v in values if isinstance(v, str) and v.strip()]
    mapping: dict[str, str] = {}
    for kind, name in names:
        digest = hashlib.sha256(f"{salt}|{kind}|{name.upper()}".encode()).hexdigest()[:5]
        mapping.setdefault(name, f"{ID_PREFIX.get(kind, 'NAME')}_{digest}")
    # Names with "_", digits or "." are never ordinary words: match them case-insensitively.
    # Plain-word names (e.g. a database called RAW) are left alone when written in lowercase
    # prose ("rebuilt from raw data"), so write identifiers in upper case or in backticks.
    patterns = [(re.compile(r"(?<![A-Za-z0-9_])" + re.escape(n) + r"(?![A-Za-z0-9_])", re.I), t,
                 bool(re.fullmatch(r"[A-Za-z]+", n)))
                for n, t in sorted(mapping.items(), key=lambda kv: -len(kv[0]))]

    def scrub(value):
        if isinstance(value, str):
            for rx, token, plain_word in patterns:
                value = rx.sub(lambda m: m.group(0) if plain_word and m.group(0).islower() else token, value)
            return value
        if isinstance(value, list):
            return [scrub(v) for v in value]
        if isinstance(value, dict):
            return {k: scrub(v) for k, v in value.items()}
        return value

    return scrub, mapping


def anonymize(doc: dict, salt: str) -> tuple[dict, dict]:
    scrub, mapping = make_scrubber(doc, salt)
    out = scrub(copy.deepcopy({k: v for k, v in doc.items() if k != "identifiers"}))
    out["meta"]["anonymized"] = True
    return out, mapping


def spend_share(amount, summary: dict, meta: dict):
    """Monthly savings as a share of monthly spend (spend is for the period)."""
    days = meta["period"].get("days")
    if not summary.get("total_spend") or not days:
        return None
    return amount / (summary["total_spend"] * 30 / days)


# ------------------------------------------------------------------------------ formatting
def money(x, cur: str) -> str:
    if x is None:
        return "—"
    sym = SYMBOLS.get(cur, "")
    txt = f"{x:,.0f}" if abs(x) >= 10 or float(x).is_integer() else f"{x:,.2f}"
    return f"{'-' if x < 0 else ''}{sym}{txt.lstrip('-')}" if sym else f"{txt} {cur}"


def nice_max(v: float) -> float:
    """Round an axis maximum up to 1, 2, 2.5 or 5 × a power of ten."""
    if v <= 0:
        return 1
    mag = 10 ** (len(str(int(v))) - 1)
    for step in (1, 2, 2.5, 5, 10):
        if step * mag >= v:
            return step * mag
    return 10 * mag


def money_range(lo, hi, cur: str) -> str:
    return money(lo, cur) if lo == hi else f"{money(lo, cur)}–{money(hi, cur)}"


def pct(x) -> str:
    return "—" if x is None else (f"{x * 100:.1f}%" if abs(x) < 0.1 else f"{x * 100:.0f}%")


def change(cur_amt, prev_amt) -> str:
    if cur_amt is None or not prev_amt:
        return "—"
    d = cur_amt - prev_amt
    if abs(d / prev_amt) < 0.0005:
        return "flat"
    return f"{'+' if d >= 0 else ''}{pct(d / prev_amt)}"


def rate_line(meta: dict) -> str:
    cur = meta["currency"]
    unit_price = money(meta["unit_price"], cur) if meta["unit_price"] >= 100 else f"{SYMBOLS.get(cur, '')}{meta['unit_price']:.2f}"
    line = f"{unit_price} per {meta['unit']} ({meta['unit_price_source']})"
    if meta.get("storage_price_per_tb_month") is not None:
        line += (f"; storage {SYMBOLS.get(cur, '')}{meta['storage_price_per_tb_month']}/TB-month "
                 f"({meta.get('storage_price_source', 'assumed')})")
    return line


def report_title(meta: dict) -> str:
    return meta.get("title") or f"{meta['platform']} cost investigation: {meta['account']}"


def time_range(t) -> str:
    """{"low": 20, "high": 35, "unit": "min per run"} -> "20–35 min per run"."""
    if not t:
        return ""
    lo, hi = t.get("low"), t.get("high")
    fmt = lambda v: f"{v:,.0f}" if abs(v) >= 10 or float(v).is_integer() else f"{v:,.1f}"  # noqa: E731
    return (fmt(lo) if lo == hi else f"{fmt(lo)}–{fmt(hi)}") + f" {t.get('unit', 'min per run')}"


COMMENT = {"sql": "--", "scala": "//", "java": "//", "python": "#", "py": "#", "bash": "#", "sh": "#",
           "yaml": "#", "properties": "#", "conf": "#", "hcl": "#", "toml": "#", "json": "//"}


def fix_code(fx: dict) -> tuple[str, str]:
    """The fix's code and language: `code` + `lang` (any language) or the older `sql` field."""
    return (fx.get("code") or fx.get("sql") or ""), (fx.get("lang") or "sql")


def top_actions(doc: dict) -> list[str]:
    if doc["summary"].get("top_actions"):
        return doc["summary"]["top_actions"][:3]
    cur = doc["meta"]["currency"]
    return [f"{f['title']}: {money_range(f['savings']['low'], f['savings']['high'], cur)}/month, "
            f"{f['effort'].lower()} effort" for f in ordered_findings(doc)[:3]]


def tenant_columns(sp: dict) -> list[str]:
    """Tenant table headers, labeled with each column's data window when given."""
    def label(name, key):
        return f"{name} ({sp[key]})" if sp.get(key) else name
    return ["Database / tenant", label("Compute", "by_tenant_compute_window"),
            label("Storage", "by_tenant_storage_window"), "Share"]


def finding_key(f: dict) -> str:
    return (f.get("pattern") or f["title"]).upper() + "|" + ",".join(sorted(r.upper() for r in f.get("resources") or []))


def compare_runs(doc: dict, prev: dict) -> dict:
    now = {finding_key(f): f for f in doc["findings"]}
    before = {finding_key(f): f for f in prev.get("findings") or []}
    return {
        "previous_generated": prev.get("meta", {}).get("generated"),
        "previous_total": prev.get("summary", {}).get("total_spend"),
        "resolved": [before[k] for k in before if k not in now],
        "new": [now[k] for k in now if k not in before],
        "open": [now[k] for k in now if k in before],
    }


# -------------------------------------------------------------------------------- markdown
def md_table(columns: list, rows: list) -> str:
    def cell(v):
        return str("" if v is None else v).replace("|", "\\|").replace("\n", " ")
    out = ["| " + " | ".join(cell(c) for c in columns) + " |", "|" + "---|" * len(columns)]
    out += ["| " + " | ".join(cell(v) for v in r) + " |" for r in rows]
    return "\n".join(out)


def render_markdown(doc: dict, comparison: dict | None = None, summary_only: bool = False) -> str:
    m, s, sp = doc["meta"], doc["summary"], doc["spend"]
    cur = m["currency"]
    L = []
    if m.get("note"):
        L.append(f"> **{m['note']}**\n")
    if m.get("anonymized"):
        L.append("> Names in this report are anonymized.\n")
    L.append(f"# {report_title(m)}\n")
    head = [f"**Period:** {m['period']['start']} – {m['period']['end']}"
            + (f" ({m['period']['days']} days)" if m["period"].get("days") else ""),
            f"**Generated:** {m['generated']}", f"**Rate:** {rate_line(m)}"]
    if m.get("data_latency"):
        head.append(f"**Data latency:** {m['data_latency']}")
    L.append(" · ".join(head) + "\n")
    if m["unit_price_source"] == "assumed":
        L.append(f"> **Assumed rate.** Dollar figures use an assumed {rate_line(m)}. Replace it with your contract rate.\n")

    L.append("## 1. Executive summary\n")
    L.append(s["text"].strip() + "\n")
    lo_share, hi_share = spend_share(s["savings_low"], s, m), spend_share(s["savings_high"], s, m)
    L.append(f"**Estimated savings:** {money_range(s['savings_low'], s['savings_high'], cur)}/month"
             + (f" ({pct(lo_share)}–{pct(hi_share)} of monthly spend)" if lo_share is not None else "") + "\n")
    if s.get("time_saved"):
        L.append(f"**Estimated time saved:** {time_range(s['time_saved'])}\n")
    L.append("**Top actions**\n")
    L += [f"{i}. {a}" for i, a in enumerate(top_actions(doc), 1)]
    L.append("")

    if comparison:
        L.append(f"## Since the last run ({comparison['previous_generated']})\n")
        if comparison.get("previous_total"):
            L.append(f"Spend: {money(comparison['previous_total'], cur)} → {money(s['total_spend'], cur)} "
                     f"({change(s['total_spend'], comparison['previous_total'])}).\n")
        for label, items in (("Resolved", comparison["resolved"]), ("New", comparison["new"]),
                             ("Still open", comparison["open"])):
            L.append(f"- **{label}:** " + ("; ".join(f["title"] for f in items) if items else "none"))
        L.append("")

    L.append("## 2. Spend breakdown\n")
    total = sum(c["amount"] for c in sp["categories"]) or 1
    rows = [[c["name"], money(c["amount"], cur) + (f" ({c['units']:,.0f} {m['unit']}s)" if c.get("units") is not None else ""),
             pct(c["amount"] / total), change(c["amount"], c.get("previous_amount"))] for c in sp["categories"]]
    rows.append(["**Total**", f"**{money(total, cur)}**", "100%",
                 change(total, sum(c.get("previous_amount") or 0 for c in sp["categories"]) or None)])
    L.append(md_table(["Category", "Spend (period)", "Share", "vs. previous period"], rows) + "\n")
    if sp["resources"]:
        rows = [[f"`{r['name']}`", r.get("detail", ""), money(r["amount"], cur),
                 f"{r['units']:,.0f}" if r.get("units") is not None else "—",
                 change(r["amount"], r.get("previous_amount")), pct(r.get("idle_share")), r.get("note", "")]
                for r in sp["resources"]]
        L.append(md_table(["Resource", "Detail", "Spend", f"{m['unit'].capitalize()}s", "vs. previous", "Idle", "Note"], rows) + "\n")
    if sp.get("trend_note"):
        L.append(f"**Trend:** {sp['trend_note']}\n")
    if sp.get("by_tenant"):
        L.append("**Cost by database / tenant**" + (f" ({sp['by_tenant_note']})" if sp.get("by_tenant_note") else "") + "\n")
        L.append(md_table(tenant_columns(sp),
                          [[t["name"], money(t.get("compute"), cur), money(t.get("storage"), cur), pct(t.get("share"))]
                           for t in sp["by_tenant"]]) + "\n")

    L.append("## 3. Findings\n")
    findings = ordered_findings(doc)
    has_time = any(f.get("time_saved") for f in findings)
    if summary_only:
        L.append(md_table(["#", "Finding", "Est. savings / month"] + (["Time saved"] if has_time else [])
                          + ["Confidence", "Risk / effort"],
                          [[f["id"], f["title"], money_range(f["savings"]["low"], f["savings"]["high"], cur)]
                           + ([time_range(f.get("time_saved")) or "—"] if has_time else [])
                           + [f["savings"]["confidence"], f"{f['risk']} / {f['effort']}"] for f in findings]) + "\n")
    for f in ([] if summary_only else findings):
        sv, fx = f["savings"], f["fix"]
        L.append(f"### {f['id']}. {f['title']}\n")
        L.append(f"- **What:** {f['what']}")
        ev = f["evidence"].strip()
        L.append("- **Evidence:** " + (ev if "\n" not in ev else "\n  " + ev.replace("\n", "\n  "))
                 + f" (queries: {', '.join(f'`{q}`' for q in f['queries'])})")
        if f.get("window"):
            L.append(f"- **Data window:** {f['window']}")
        if f.get("evidence_table"):
            t = f["evidence_table"]
            L.append("\n" + "\n".join("  " + line for line in md_table(t["columns"], t["rows"]).splitlines()) + "\n")
        L.append(f"- **Why it costs money:** {f['why']}")
        L.append(f"- **Recommended fix:** {fx.get('summary', '')}")
        body, lang = fix_code(fx)
        if body:
            cm = COMMENT.get(lang, "#")
            code = (f"{cm} Run as a role with {fx['privilege']}. Review first.\n" if fx.get("privilege") else "") + body.strip()
            if fx.get("rollback"):
                code += f"\n{cm} Rollback:\n" + "\n".join(f"{cm} " + line for line in fx["rollback"].strip().splitlines())
            L.append(f"  ```{lang}\n  " + code.replace("\n", "\n  ") + "\n  ```")
        elif fx.get("rollback"):
            L.append(f"  Rollback: {fx['rollback']}")
        if f.get("time_saved"):
            L.append(f"- **Estimated time saved:** {time_range(f['time_saved'])}")
        L.append(f"- **Estimated savings:** {money_range(sv['low'], sv['high'], cur)}/month · {sv['confidence']} confidence. "
                 f"{sv['formula']}" + (f" Assumptions: {sv['assumptions']}" if sv.get("assumptions") else ""))
        L.append(f"- **Risk / effort:** {f['risk']} / {f['effort']}" + (f". {f['risk_note']}" if f.get("risk_note") else ""))
        if f.get("overlaps"):
            L.append(f"- **Overlaps with:** {', '.join(f['overlaps'])}")
        L.append("")
    L.append(f"**Total estimated savings:** {money_range(s['savings_low'], s['savings_high'], cur)}/month"
             + (f" (overlap-adjusted: {s['overlap_note']})" if s.get("overlap_note") else " (overlap-adjusted)") + "\n")

    if not summary_only:
        L.append("## 4. Things that looked fine\n")
        L += [f"- {x}" for x in doc["looked_fine"]] or ["- (none recorded)"]
        L.append("\n## 5. Caveats and data gaps\n")
        L += [f"- {x}" for x in doc["caveats"]] or ["- (none recorded)"]
        L.append("\n## Appendix: method\n")
        meth = doc["method"]
        L.append(f"- **Queries:** {meth.get('queries_run', '')}")
        L.append(f"- **Tooling:** {meth.get('tooling', '')}, role `{meth.get('role', '')}`")
        if m.get("investigation_cost"):
            ic = m["investigation_cost"]
            L.append(f"- **Investigation cost:** about {ic.get('units', '?')} {m['unit']}s"
                     + (f" ({ic['minutes']} minutes of runtime)" if ic.get("minutes") is not None else ""))
        if doc.get("run_log"):
            L.append("\n**Run log**\n")
            L.append(md_table(["Query", "Issue", "What we did"],
                              [[r.get("part", ""), r.get("issue", ""), r.get("action", "")] for r in doc["run_log"]]))
    return "\n".join(L).rstrip() + "\n"


# ------------------------------------------------------------------------------------ html
def esc(x) -> str:
    return html.escape("" if x is None else str(x), quote=True)


def inline(text) -> str:
    out = esc(text)
    out = re.sub(r"`([^`]+)`", r"<code>\1</code>", out)
    return re.sub(r"\*\*([^*]+)\*\*", r"<strong>\1</strong>", out)


def block(text) -> str:
    parts, items = [], []
    for line in str(text or "").strip().splitlines():
        if line.lstrip().startswith("- "):
            items.append(f"<li>{inline(line.lstrip()[2:])}</li>")
            continue
        if items:
            parts.append("<ul>" + "".join(items) + "</ul>"); items = []
        if line.strip():
            parts.append(f"<p>{inline(line)}</p>")
    if items:
        parts.append("<ul>" + "".join(items) + "</ul>")
    return "".join(parts)


def html_table(columns, rows, numeric=None, sortable=True) -> str:
    numeric = numeric or set()
    head = "".join(f"<th>{esc(c)}</th>" for c in columns)
    body = []
    for r in rows:
        cells = []
        for k, v in enumerate(r):
            if isinstance(v, tuple):  # (display html, sort value)
                cells.append(f'<td class="num" data-sort="{esc(v[1])}">{v[0]}</td>')
            else:
                cells.append(f'<td class="{"num" if k in numeric else ""}">{v}</td>')
        body.append("<tr>" + "".join(cells) + "</tr>")
    return f'<table class="{"sortable" if sortable else ""}"><thead><tr>{head}</tr></thead><tbody>{"".join(body)}</tbody></table>'


def svg_stacked_daily(daily: list, categories: list, cur: str) -> str:
    if not daily:
        return ""
    W, H, left, bottom, top = 760, 240, 56, 28, 12
    totals = [sum((d.get("values") or {}).values()) for d in daily]
    vmax = nice_max(max(totals))
    n = len(daily)
    bw = (W - left - 8) / n
    out = [f'<svg viewBox="0 0 {W} {H + 26}" role="img" aria-label="Daily spend by category" class="chart">']
    for k in range(5):  # grid + y labels
        v = vmax * k / 4
        y = top + (H - top - bottom) * (1 - k / 4)
        out.append(f'<line x1="{left}" x2="{W - 4}" y1="{y:.1f}" y2="{y:.1f}" class="grid"/>'
                   f'<text x="{left - 6}" y="{y + 4:.1f}" class="axis" text-anchor="end">{esc(money(v, cur))}</text>')
    for i, d in enumerate(daily):
        x, base = left + i * bw, H - bottom
        for j, cat in enumerate(categories):
            v = (d.get("values") or {}).get(cat, 0) or 0
            h = (H - top - bottom) * v / vmax
            base -= h
            out.append(f'<rect x="{x + 1:.1f}" y="{base:.1f}" width="{max(bw - 2, 1):.1f}" height="{h:.1f}" '
                       f'fill="{PALETTE[j % len(PALETTE)]}"><title>{esc(d["date"])} · {esc(cat)}: {esc(money(v, cur))}</title></rect>')
        if i % max(1, n // 6) == 0:
            out.append(f'<text x="{x + bw / 2:.1f}" y="{H - bottom + 16}" class="axis" text-anchor="middle">{esc(d["date"][5:])}</text>')
    lx = left
    for j, cat in enumerate(categories):
        out.append(f'<rect x="{lx}" y="{H + 10}" width="10" height="10" fill="{PALETTE[j % len(PALETTE)]}"/>'
                   f'<text x="{lx + 14}" y="{H + 19}" class="axis">{esc(cat)}</text>')
        lx += 22 + 7 * len(cat)
    out.append("</svg>")
    return "".join(out)


def svg_resources(resources: list, cur: str) -> str:
    if not resources:
        return ""
    rows = resources[:10]
    vmax = max(max(r["amount"], r.get("previous_amount") or 0) for r in rows) or 1
    W, label_w, row_h = 760, 190, 34
    H = row_h * len(rows) + 30
    out = [f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="Top resources, current vs previous" class="chart">']
    for i, r in enumerate(rows):
        y = 8 + i * row_h
        w_now = (W - label_w - 110) * r["amount"] / vmax
        out.append(f'<text x="{label_w - 8}" y="{y + 15}" class="axis" text-anchor="end">{esc(r["name"])}</text>'
                   f'<rect x="{label_w}" y="{y + 2}" width="{w_now:.1f}" height="14" fill="{PALETTE[0]}">'
                   f'<title>{esc(r["name"])}: {esc(money(r["amount"], cur))}</title></rect>'
                   f'<text x="{label_w + w_now + 6:.1f}" y="{y + 14}" class="axis">{esc(money(r["amount"], cur))}</text>')
        if r.get("previous_amount") is not None:
            w_prev = (W - label_w - 110) * r["previous_amount"] / vmax
            out.append(f'<rect x="{label_w}" y="{y + 18}" width="{w_prev:.1f}" height="7" class="prev">'
                       f'<title>previous: {esc(money(r["previous_amount"], cur))}</title></rect>')
    out.append(f'<rect x="{label_w}" y="{H - 16}" width="10" height="10" fill="{PALETTE[0]}"/>'
               f'<text x="{label_w + 14}" y="{H - 7}" class="axis">this period</text>'
               f'<rect x="{label_w + 100}" y="{H - 13}" width="10" height="5" class="prev"/>'
               f'<text x="{label_w + 114}" y="{H - 7}" class="axis">previous period</text></svg>')
    return "".join(out)


def svg_savings(findings: list, cur: str) -> str:
    if not findings:
        return ""
    vmax = max(f["savings"]["high"] for f in findings) or 1
    W, label_w, row_h = 760, 70, 26
    H = row_h * len(findings) + 10
    out = [f'<svg viewBox="0 0 {W} {H}" role="img" aria-label="Estimated monthly savings per finding" class="chart">']
    for i, f in enumerate(findings):
        y = 6 + i * row_h
        lo, hi = f["savings"]["low"], f["savings"]["high"]
        x0 = label_w + (W - label_w - 150) * lo / vmax
        x1 = label_w + (W - label_w - 150) * hi / vmax
        color = CONF_COLOR.get(f["savings"]["confidence"], "#888")
        out.append(f'<text x="{label_w - 8}" y="{y + 13}" class="axis" text-anchor="end">{esc(f["id"])}</text>'
                   f'<line x1="{label_w}" x2="{x0:.1f}" y1="{y + 9}" y2="{y + 9}" class="grid"/>'
                   f'<rect x="{x0:.1f}" y="{y + 2}" width="{max(x1 - x0, 3):.1f}" height="14" rx="3" fill="{color}">'
                   f'<title>{esc(f["title"])}: {esc(money_range(lo, hi, cur))}/month ({esc(f["savings"]["confidence"])})</title></rect>'
                   f'<text x="{x1 + 6:.1f}" y="{y + 13}" class="axis">{esc(money_range(lo, hi, cur))}</text>')
    out.append("</svg>")
    return "".join(out)


CSS = """
:root{--bg:#fff;--fg:#1d1d1f;--muted:#6b6b70;--line:#e4e4e8;--card:#f7f7f9;--code:#f2f2f5;--accent:#2f5fb3;--warn:#fff4d6;--warnfg:#6b4e00;--prev:#c5cbd6}
@media (prefers-color-scheme:dark){:root{--bg:#141416;--fg:#ececf0;--muted:#a0a0a8;--line:#2c2c31;--card:#1c1c20;--code:#222227;--accent:#8fb0ff;--warn:#3a3020;--warnfg:#f3d68a;--prev:#4a5163}}
*{box-sizing:border-box}body{margin:0;background:var(--bg);color:var(--fg);font:15px/1.55 -apple-system,BlinkMacSystemFont,"Segoe UI",Roboto,Helvetica,Arial,sans-serif}
main{max-width:980px;margin:0 auto;padding:28px 22px 60px}h1{font-size:26px;margin:0 0 6px}h2{font-size:20px;margin:34px 0 10px;padding-top:8px;border-top:1px solid var(--line)}
h3{font-size:16px;margin:0}.meta{color:var(--muted);font-size:13px}.banner{background:var(--warn);color:var(--warnfg);padding:10px 14px;border-radius:8px;margin:14px 0;font-size:14px}
.kpis{display:grid;grid-template-columns:repeat(auto-fit,minmax(200px,1fr));gap:12px;margin:18px 0}.kpi{background:var(--card);border:1px solid var(--line);border-radius:10px;padding:12px 14px}
.kpi .v{font-size:22px;font-weight:650}.kpi .l{color:var(--muted);font-size:12px;text-transform:uppercase;letter-spacing:.04em}
table{border-collapse:collapse;width:100%;margin:10px 0 14px;font-size:14px}th,td{border-bottom:1px solid var(--line);padding:6px 8px;text-align:left;vertical-align:top}
th{font-weight:600;color:var(--muted);font-size:12px;text-transform:uppercase;letter-spacing:.03em}table.sortable th{cursor:pointer;user-select:none}table.sortable th:after{content:" ↕";opacity:.35}
td.num{text-align:right;font-variant-numeric:tabular-nums;white-space:nowrap}code{background:var(--code);padding:1px 5px;border-radius:4px;font:13px ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
.finding{background:var(--card);border:1px solid var(--line);border-radius:12px;padding:16px 18px;margin:14px 0}.finding .head{display:flex;justify-content:space-between;gap:16px;align-items:baseline;flex-wrap:wrap}
.save{font-weight:650;white-space:nowrap}.badge{display:inline-block;font-size:11px;font-weight:650;padding:2px 8px;border-radius:999px;color:#fff;margin-left:6px;vertical-align:1px}
.tag{display:inline-block;font-size:11px;padding:1px 7px;border:1px solid var(--line);border-radius:999px;color:var(--muted);margin-left:4px}
dl{display:grid;grid-template-columns:150px 1fr;gap:6px 14px;margin:12px 0 0}dt{color:var(--muted);font-size:13px}dd{margin:0;min-width:0}dd p{margin:0 0 6px}dd ul{margin:0;padding-left:18px}
details{margin:6px 0}summary{cursor:pointer;color:var(--accent)}.codebox{position:relative;margin:8px 0}.codebox pre{background:var(--code);border-radius:8px;padding:12px 14px;overflow:auto;margin:0;font:13px/1.45 ui-monospace,SFMono-Regular,Menlo,Consolas,monospace}
.codebox .lbl{font-size:12px;color:var(--muted);margin-bottom:3px}.copy{position:absolute;top:22px;right:8px;font-size:12px;border:1px solid var(--line);background:var(--bg);color:var(--fg);border-radius:6px;padding:3px 9px;cursor:pointer}
.chart{width:100%;height:auto;margin:6px 0 10px}.chart .axis{font-size:11px;fill:var(--muted)}.chart .grid{stroke:var(--line);stroke-width:1}.chart .prev{fill:var(--prev)}
.toolbar{display:flex;gap:8px;margin:14px 0}.toolbar button{font-size:13px;border:1px solid var(--line);background:var(--card);color:var(--fg);border-radius:8px;padding:5px 12px;cursor:pointer}
body.summary .detail{display:none}ol li{margin:3px 0}
@media print{.toolbar,.copy{display:none}.finding{break-inside:avoid}}
"""

JS = """
document.querySelectorAll('table.sortable th').forEach(function(th,i){th.addEventListener('click',function(){
 var t=th.closest('table'),b=t.tBodies[0],rows=Array.from(b.rows),asc=th.dataset.dir!=='asc';
 t.querySelectorAll('th').forEach(function(h){delete h.dataset.dir});th.dataset.dir=asc?'asc':'desc';
 function key(r){var c=r.cells[i];if(!c)return '';var s=c.dataset.sort;if(s!==undefined&&s!=='')return parseFloat(s);
  var n=parseFloat(c.textContent.replace(/[^0-9.\\-]/g,''));return isNaN(n)?c.textContent.toLowerCase():n}
 rows.sort(function(a,b){var x=key(a),y=key(b);return (x>y?1:x<y?-1:0)*(asc?1:-1)});rows.forEach(function(r){b.appendChild(r)})})});
document.querySelectorAll('button.copy').forEach(function(btn){btn.addEventListener('click',function(){
 var txt=document.getElementById(btn.dataset.target).textContent;
 function done(){btn.textContent='Copied';setTimeout(function(){btn.textContent='Copy'},1500)}
 if(navigator.clipboard&&navigator.clipboard.writeText){navigator.clipboard.writeText(txt).then(done,function(){})}
 else{var r=document.createRange();r.selectNodeContents(document.getElementById(btn.dataset.target));var s=getSelection();s.removeAllRanges();s.addRange(r);document.execCommand('copy');done()}})});
var tg=document.getElementById('toggle-summary');if(tg){tg.addEventListener('click',function(){document.body.classList.toggle('summary');
 tg.textContent=document.body.classList.contains('summary')?'Show full report':'Summary view'})}
var ex=document.getElementById('expand-all');if(ex){ex.addEventListener('click',function(){var open=ex.dataset.open!=='1';
 document.querySelectorAll('details').forEach(function(d){d.open=open});ex.dataset.open=open?'1':'0';ex.textContent=open?'Collapse evidence':'Expand evidence'})}
window.addEventListener('beforeprint',function(){document.querySelectorAll('details').forEach(function(d){d.open=true})});
"""


def badge(conf: str) -> str:
    return f'<span class="badge" style="background:{CONF_COLOR.get(conf, "#888")}">{esc(conf)} confidence</span>'


def render_html(doc: dict, comparison: dict | None = None, summary_only: bool = False) -> str:
    m, s, sp = doc["meta"], doc["summary"], doc["spend"]
    cur = m["currency"]
    findings = ordered_findings(doc)
    H = []
    H.append(f"<h1>{esc(report_title(m))}</h1>")
    H.append(f'<div class="meta">Period {esc(m["period"]["start"])} – {esc(m["period"]["end"])}'
             + (f' ({esc(m["period"]["days"])} days)' if m["period"].get("days") else "")
             + f' · Generated {esc(m["generated"])} · Rate {esc(rate_line(m))}'
             + (f' · {esc(m["data_latency"])}' if m.get("data_latency") else "") + "</div>")
    if m.get("note"):
        H.append(f'<div class="banner"><strong>{inline(m["note"])}</strong></div>')
    if m["unit_price_source"] == "assumed":
        H.append(f'<div class="banner"><strong>Assumed rate.</strong> Dollar figures use an assumed {esc(rate_line(m))}. '
                 "Replace it with your contract rate before sharing.</div>")
    if m.get("anonymized"):
        H.append('<div class="banner">Names in this report are anonymized.</div>')
    if not summary_only:
        H.append('<div class="toolbar"><button id="toggle-summary">Summary view</button>'
                 '<button id="expand-all">Expand evidence</button></div>')

    lo_share, hi_share = spend_share(s["savings_low"], s, m), spend_share(s["savings_high"], s, m)
    share_txt = f" ({pct(lo_share)}–{pct(hi_share)} of monthly spend)" if lo_share is not None else ""
    kpis = [("Spend in period", money(s["total_spend"], cur)
             + (f' <span class="meta">({change(s["total_spend"], s.get("previous_spend"))} vs. previous)</span>'
                if s.get("previous_spend") else "")),
            ("Estimated savings / month", f"{money_range(s['savings_low'], s['savings_high'], cur)}")]
    if s.get("time_saved"):
        kpis.append(("Estimated time saved", esc(time_range(s["time_saved"]))))
    kpis.append(("Findings", f"{len(findings)}"))
    H.append('<div class="kpis">' + "".join(f'<div class="kpi"><div class="l">{esc(l)}</div><div class="v">{v}</div></div>'
                                             for l, v in kpis) + "</div>")

    H.append("<h2>1. Executive summary</h2>" + block(s["text"]))
    H.append(f"<p><strong>Estimated savings:</strong> {esc(money_range(s['savings_low'], s['savings_high'], cur))}/month"
             f"{esc(share_txt)}</p>")
    if s.get("time_saved"):
        H.append(f"<p><strong>Estimated time saved:</strong> {esc(time_range(s['time_saved']))}</p>")
    H.append("<p><strong>Top actions</strong></p><ol>" + "".join(f"<li>{inline(a)}</li>" for a in top_actions(doc)) + "</ol>")

    if comparison:
        H.append(f"<h2>Since the last run ({esc(comparison['previous_generated'])})</h2>")
        if comparison.get("previous_total"):
            H.append(f"<p>Spend: {esc(money(comparison['previous_total'], cur))} → {esc(money(s['total_spend'], cur))} "
                     f"({esc(change(s['total_spend'], comparison['previous_total']))}).</p>")
        H.append("<ul>" + "".join(
            f"<li><strong>{label}:</strong> {inline('; '.join(f['title'] for f in items)) if items else 'none'}</li>"
            for label, items in (("Resolved", comparison["resolved"]), ("New", comparison["new"]),
                                 ("Still open", comparison["open"]))) + "</ul>")

    H.append("<h2>2. Spend breakdown</h2>")
    cats = [c["name"] for c in sp["categories"]]
    if sp.get("daily"):
        H.append(svg_stacked_daily(sp["daily"], cats, cur))
    total = sum(c["amount"] for c in sp["categories"]) or 1
    prev_total = sum(c.get("previous_amount") or 0 for c in sp["categories"]) or None
    rows = [[esc(c["name"]), (esc(money(c["amount"], cur)), c["amount"]),
             (esc(f"{c['units']:,.0f}") if c.get("units") is not None else "—", c.get("units") or 0),
             (esc(pct(c["amount"] / total)), c["amount"] / total),
             (esc(change(c["amount"], c.get("previous_amount"))), (c["amount"] - (c.get("previous_amount") or 0)))]
            for c in sp["categories"]]
    rows.append(["<strong>Total</strong>", (f"<strong>{esc(money(total, cur))}</strong>", total), ("", 0), ("100%", 1),
                 (esc(change(total, prev_total)), 0)])
    H.append(html_table(["Category", "Spend", f"{m['unit'].capitalize()}s", "Share", "vs. previous"], rows))
    if sp["resources"]:
        H.append(svg_resources(sp["resources"], cur))
        H.append(html_table(["Resource", "Detail", "Spend", "vs. previous", "Idle", "Note"],
                            [[f"<code>{esc(r['name'])}</code>", esc(r.get("detail", "")), (esc(money(r["amount"], cur)), r["amount"]),
                              (esc(change(r["amount"], r.get("previous_amount"))), r["amount"] - (r.get("previous_amount") or 0)),
                              (esc(pct(r.get("idle_share"))), r.get("idle_share") or 0), inline(r.get("note", ""))]
                             for r in sp["resources"]]))
    if sp.get("trend_note"):
        H.append(f"<p><strong>Trend:</strong> {inline(sp['trend_note'])}</p>")
    if sp.get("by_tenant"):
        H.append("<h3>Cost by database / tenant</h3>"
                 + (f'<p class="meta">{inline(sp["by_tenant_note"])}</p>' if sp.get("by_tenant_note") else ""))
        H.append(html_table(tenant_columns(sp),
                            [[esc(t["name"]), (esc(money(t.get("compute"), cur)), t.get("compute") or 0),
                              (esc(money(t.get("storage"), cur)), t.get("storage") or 0),
                              (esc(pct(t.get("share"))), t.get("share") or 0)] for t in sp["by_tenant"]]))

    H.append("<h2>3. Findings</h2>")
    H.append(svg_savings(findings, cur))
    has_time = any(f.get("time_saved") for f in findings)
    H.append(html_table(["#", "Finding", "Est. savings / month"] + (["Time saved"] if has_time else [])
                        + ["Confidence", "Risk / effort"],
                        [[esc(f["id"]), inline(f["title"]),
                          (esc(money_range(f["savings"]["low"], f["savings"]["high"], cur)), f["savings"]["low"])]
                         + ([(esc(time_range(f.get("time_saved")) or "—"), (f.get("time_saved") or {}).get("low", 0))]
                            if has_time else [])
                         + [esc(f["savings"]["confidence"]), esc(f"{f['risk']} / {f['effort']}")] for f in findings]))
    for n, f in enumerate([] if summary_only else findings):
        sv, fx = f["savings"], f["fix"]
        tags = "".join(f'<span class="tag">{esc(t)}</span>' for t in [f.get("pattern")] + (f.get("resources") or []) if t)
        H.append(f'<div class="finding detail" id="{esc(f["id"])}"><div class="head"><h3>{esc(f["id"])}. {inline(f["title"])}{tags}</h3>'
                 f'<div class="save">{esc(money_range(sv["low"], sv["high"], cur))}/month'
                 + (f' · {esc(time_range(f["time_saved"]))}' if f.get("time_saved") else "")
                 + f'{badge(sv["confidence"])}</div></div><dl>')
        H.append(f"<dt>What</dt><dd>{block(f['what'])}</dd>")
        ev = block(f["evidence"]) + (html_table(f["evidence_table"]["columns"],
                                                [[esc(v) for v in r] for r in f["evidence_table"]["rows"]], sortable=False)
                                     if f.get("evidence_table") else "")
        H.append(f"<dt>Evidence</dt><dd><details><summary>Show evidence (queries: {esc(', '.join(f['queries']))})</summary>{ev}</details></dd>")
        if f.get("window"):
            H.append(f"<dt>Data window</dt><dd>{inline(f['window'])}</dd>")
        H.append(f"<dt>Why it costs money</dt><dd>{block(f['why'])}</dd>")
        fix = block(fx.get("summary", ""))
        body, lang = fix_code(fx)
        if body:
            fix += (f'<div class="codebox"><div class="lbl">Fix{(" (" + esc(fx["lang"]) + ")") if fx.get("lang") else ""}{(" · run as a role with " + esc(fx["privilege"])) if fx.get("privilege") else ""}'
                    f' · review first</div><button class="copy" data-target="fix-{n}">Copy</button><pre id="fix-{n}">{esc(body.strip())}</pre></div>')
        if fx.get("rollback"):
            fix += (f'<div class="codebox"><div class="lbl">Rollback</div><button class="copy" data-target="rb-{n}">Copy</button>'
                    f'<pre id="rb-{n}">{esc(fx["rollback"].strip())}</pre></div>')
        H.append(f"<dt>Recommended fix</dt><dd>{fix}</dd>")
        if f.get("time_saved"):
            H.append(f"<dt>Estimated time saved</dt><dd>{esc(time_range(f['time_saved']))}</dd>")
        H.append(f"<dt>Estimated savings</dt><dd><p>{esc(money_range(sv['low'], sv['high'], cur))}/month · {esc(sv['confidence'])} confidence</p>"
                 f"<details><summary>Formula and assumptions</summary>{block(sv['formula'])}"
                 f"{block('Assumptions: ' + sv['assumptions']) if sv.get('assumptions') else ''}</details></dd>")
        H.append(f"<dt>Risk / effort</dt><dd>{esc(f['risk'])} / {esc(f['effort'])}"
                 f"{'. ' + inline(f['risk_note']) if f.get('risk_note') else ''}</dd>")
        if f.get("overlaps"):
            H.append(f"<dt>Overlaps with</dt><dd>{esc(', '.join(f['overlaps']))}</dd>")
        H.append("</dl></div>")
    H.append(f"<p><strong>Total estimated savings:</strong> {esc(money_range(s['savings_low'], s['savings_high'], cur))}/month, "
             f"overlap-adjusted{': ' + inline(s['overlap_note']) if s.get('overlap_note') else ''}.</p>")

    if not summary_only:
        H.append('<div class="detail"><h2>4. Things that looked fine</h2><ul>'
                 + "".join(f"<li>{inline(x)}</li>" for x in doc["looked_fine"]) + "</ul>")
        H.append("<h2>5. Caveats and data gaps</h2><ul>" + "".join(f"<li>{inline(x)}</li>" for x in doc["caveats"]) + "</ul>")
        meth = doc["method"]
        H.append("<h2>Appendix: method</h2><ul>"
                 f"<li><strong>Queries:</strong> {inline(meth.get('queries_run', ''))}</li>"
                 f"<li><strong>Tooling:</strong> {inline(meth.get('tooling', ''))}, role <code>{esc(meth.get('role', ''))}</code></li>"
                 + (f"<li><strong>Investigation cost:</strong> about {esc(m['investigation_cost'].get('units', '?'))} {esc(m['unit'])}s"
                    + (f" ({esc(m['investigation_cost']['minutes'])} minutes of runtime)" if m["investigation_cost"].get("minutes") is not None else "")
                    + "</li>" if m.get("investigation_cost") else "") + "</ul>")
        if doc.get("run_log"):
            H.append("<h3>Run log</h3>" + html_table(["Query", "Issue", "What we did"],
                                                    [[esc(r.get("part", "")), inline(r.get("issue", "")), inline(r.get("action", ""))]
                                                     for r in doc["run_log"]]))
        H.append("</div>")

    title = report_title(m)
    csp = "default-src 'none'; style-src 'unsafe-inline'; script-src 'unsafe-inline'; img-src data:; base-uri 'none'; form-action 'none'"
    return (f'<!doctype html><html lang="en"><head><meta charset="utf-8">'
            f'<meta http-equiv="Content-Security-Policy" content="{csp}">'
            f'<meta name="viewport" content="width=device-width, initial-scale=1"><meta name="referrer" content="no-referrer">'
            f"<title>{esc(title)}</title><style>{CSS}</style></head><body><main>{''.join(H)}"
            f'<p class="meta" style="margin-top:40px">Generated by costsleuth. This file makes no network requests.</p>'
            f"</main><script>{JS}</script></body></html>\n")


# ------------------------------------------------------------------------------------ main
def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("findings", help="findings JSON (see findings-format.md)")
    ap.add_argument("--md", help="write the Markdown report here")
    ap.add_argument("--html", help="write the HTML report here")
    ap.add_argument("--anonymize", action="store_true", help="replace every name in `identifiers` with a hashed token")
    ap.add_argument("--salt", help="salt for --anonymize (default: random, so tokens differ per render)")
    ap.add_argument("--mapping-out", help="with --anonymize: write the name→token mapping here (keep it private)")
    ap.add_argument("--summary-only", action="store_true", help="one-page summary: no finding details or appendix")
    ap.add_argument("--compare", help="previous run's findings JSON: adds a 'Since the last run' section")
    args = ap.parse_args(argv)
    if not (args.md or args.html):
        ap.error("give --md and/or --html")

    doc = json.loads(pathlib.Path(args.findings).read_text())
    errors = validate(doc)
    if errors:
        print("findings JSON is invalid:\n  " + "\n  ".join(errors), file=sys.stderr)
        return 2
    # Compare on real names first; anonymize the comparison with the same mapping afterwards.
    comparison = compare_runs(doc, json.loads(pathlib.Path(args.compare).read_text())) if args.compare else None
    if args.anonymize:
        salt = args.salt or secrets.token_hex(8)
        scrub, _ = make_scrubber(doc, salt)
        doc, mapping = anonymize(doc, salt)
        if comparison:
            comparison = scrub(comparison)
        if args.mapping_out:
            pathlib.Path(args.mapping_out).write_text(json.dumps(mapping, indent=2))
    if args.md:
        pathlib.Path(args.md).write_text(render_markdown(doc, comparison, args.summary_only))
    if args.html:
        pathlib.Path(args.html).write_text(render_html(doc, comparison, args.summary_only))
    print(json.dumps({"ok": True, "md": args.md, "html": args.html, "findings": len(doc["findings"]),
                      "anonymized": bool(args.anonymize)}))
    return 0


if __name__ == "__main__":
    sys.exit(main())
