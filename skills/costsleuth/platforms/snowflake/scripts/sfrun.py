#!/usr/bin/env python3
"""costsleuth query runner for Snowflake.

Runs labeled parts of the costsleuth query files (or ad-hoc SQL) in ONE Snowflake session, so
SSO users log in once per batch instead of once per query. It also:

  * enforces the read-only allowlist in code (SELECT / WITH / SHOW / DESCRIBE / EXPLAIN, and
    flow-operator chains of those) and refuses everything else before connecting;
  * fills $PLACEHOLDERS from --set KEY=VALUE (with defaults) and refuses unfilled ones;
  * sets a per-session statement timeout and tags every query with QUERY_TAG='costsleuth';
  * keeps going after a failed statement and reports each result as one compact JSON line.

Examples
  python3 sfrun.py --list
  python3 sfrun.py -c costsleuth 00A 00C 00F
  python3 sfrun.py -c costsleuth --set LOOKBACK_DAYS=30 01A 01B 02 03A 05A 05B
  python3 sfrun.py -c costsleuth --set WAREHOUSE_NAME=BI_WH --set CURRENT_AUTO_SUSPEND_S=600 04A 04B 04C
  python3 sfrun.py -c costsleuth --sql "SELECT COUNT(*) FROM SNOWFLAKE.ACCOUNT_USAGE.TABLES"
  python3 sfrun.py --print 04B --set WAREHOUSE_NAME=BI_WH --set CURRENT_AUTO_SUSPEND_S=600

Requirements: Python 3.9+ and snowflake-connector-python (`pip install snowflake-connector-python`,
or without installing: `uv run --with snowflake-connector-python python3 sfrun.py ...`).
Connection settings are read from ~/.snowflake/connections.toml or config.toml, the same files the
Snowflake CLI uses. Only --list and --print work without the connector.
"""
from __future__ import annotations

import argparse
import contextlib
import datetime as dt
import decimal
import json
import math
import pathlib
import re
import sys
import time

QUERIES_DIR = pathlib.Path(__file__).resolve().parent.parent / "queries"
QUERY_TAG = "costsleuth"

LABEL_RE = re.compile(r"^-- \[([A-Z][0-9]?)\](.*)$", re.M)
PART_RE = re.compile(r"^(\d{2})([A-Z][0-9]?)?$", re.I)
PLACEHOLDER_RE = re.compile(r"(?<!\$)\$([A-Z][A-Z0-9_]*)")

DEFAULTS = {
    "LOOKBACK_DAYS": "30",
    "UNUSED_DAYS": "90",
    "MIN_TABLE_GB": "10",
    "QH_FILTER": "TRUE",
    "EXCLUDE_USERS": "''",
    "ADAPTIVE_DAYS": "1",
}
# QH_DAYS defaults to LOOKBACK_DAYS (resolved at fill time).
INT_PARAMS = {"LOOKBACK_DAYS", "QH_DAYS", "UNUSED_DAYS", "MIN_TABLE_GB", "CURRENT_AUTO_SUSPEND_S", "ADAPTIVE_DAYS"}
QUOTED_PARAMS = {"WAREHOUSE_NAME", "MODEL_IDENTIFIER", "ROLE_NAME", "MIN_START", "MAX_START", "TAG_KEY"}
FRAGMENT_PARAMS = {"TABLE_NAMES", "QH_FILTER", "EXCLUDE_USERS", "QUERY_IDS", "ADAPTIVE_WAREHOUSES"}

# Parts that get their own statement timeout (seconds), whatever --timeout says. SHOW GRANTS can
# hang on roles with thousands of grants, so the grants check is always short.
PART_TIMEOUTS = {"00B": 60}
VIEW_RE = re.compile(r"\bSNOWFLAKE\.(?:ACCOUNT_USAGE|ORGANIZATION_USAGE)\.([A-Z_]+)", re.I)

ALLOWED_FIRST = {"SELECT", "WITH", "SHOW", "DESCRIBE", "DESC", "EXPLAIN"}
ALLOWED_IN_CHAIN = {"SELECT", "WITH", "SHOW", "DESCRIBE", "DESC"}
# Statement keywords that must not appear anywhere in a read-only statement. A word followed by "("
# is a function call (GET(variant, key), the INSERT() string function), not a statement; statements
# themselves are caught by the first-keyword check, and SYSTEM$ functions are refused separately.
FORBIDDEN_WORDS = re.compile(
    r"\b(INSERT|UPDATE|DELETE|MERGE|CREATE|ALTER|DROP|UNDROP|TRUNCATE|GRANT|REVOKE|CALL|EXECUTE|"
    r"COPY|PUT|GET|REMOVE|USE|SET|UNSET|BEGIN|COMMIT|ROLLBACK)\b(?!\s*\()",
    re.I,
)


class SafetyError(Exception):
    """Raised when a statement isn't on the read-only allowlist."""


# --------------------------------------------------------------------------------------------
# SQL text handling
# --------------------------------------------------------------------------------------------
def _scan(sql: str):
    """Yield (kind, text) tokens: 'code', 'string', 'ident', 'dollar', 'comment'."""
    i, n, buf = 0, len(sql), []
    while i < n:
        c = sql[i]
        two = sql[i:i + 2]
        if two == "--":
            j = sql.find("\n", i)
            j = n if j < 0 else j
            if buf:
                yield "code", "".join(buf); buf = []
            yield "comment", sql[i:j]; i = j
        elif two == "/*":
            j = sql.find("*/", i + 2)
            j = n if j < 0 else j + 2
            if buf:
                yield "code", "".join(buf); buf = []
            yield "comment", sql[i:j]; i = j
        elif two == "$$":
            j = sql.find("$$", i + 2)
            j = n if j < 0 else j + 2
            if buf:
                yield "code", "".join(buf); buf = []
            yield "dollar", sql[i:j]; i = j
        elif c == "'":
            j = i + 1
            while j < n:
                if sql[j] == "\\":
                    j += 2
                elif sql[j] == "'":
                    if j + 1 < n and sql[j + 1] == "'":
                        j += 2
                    else:
                        j += 1
                        break
                else:
                    j += 1
            if buf:
                yield "code", "".join(buf); buf = []
            yield "string", sql[i:j]; i = j
        elif c == '"':
            j = i + 1
            while j < n:
                if sql[j] == '"':
                    if j + 1 < n and sql[j + 1] == '"':
                        j += 2
                    else:
                        j += 1
                        break
                else:
                    j += 1
            if buf:
                yield "code", "".join(buf); buf = []
            yield "ident", sql[i:j]; i = j
        else:
            buf.append(c); i += 1
    if buf:
        yield "code", "".join(buf)


def split_statements(sql: str) -> list[str]:
    """Split on top-level semicolons (ignoring ones inside strings/comments). Comments are kept."""
    stmts, cur = [], []
    for kind, text in _scan(sql):
        if kind != "code":
            cur.append(text)
            continue
        parts = text.split(";")
        for k, piece in enumerate(parts):
            cur.append(piece)
            if k < len(parts) - 1:
                stmts.append("".join(cur)); cur = []
    stmts.append("".join(cur))
    return [s.strip() for s in stmts if code_only(s).strip()]


def code_only(sql: str) -> str:
    """The statement with comments removed and string/identifier contents blanked out."""
    out = []
    for kind, text in _scan(sql):
        if kind == "code":
            out.append(text)
        elif kind in ("string", "dollar"):
            out.append(" '' ")
        elif kind == "ident":
            out.append(' "x" ')
        else:
            out.append(" ")
    return "".join(out)


def check_read_only(stmt: str) -> None:
    """Raise SafetyError unless the statement is a read-only statement on the allowlist."""
    code = code_only(stmt)
    if ";" in code:
        raise SafetyError("multiple statements in one call")
    if re.search(r"SYSTEM\$", code, re.I):
        raise SafetyError("SYSTEM$ functions are not allowed")
    segments = code.split("->>")
    for k, seg in enumerate(segments):
        words = seg.split()
        if not words:
            raise SafetyError("empty statement")
        first = words[0].upper().strip("(")
        allowed = ALLOWED_FIRST if len(segments) == 1 else ALLOWED_IN_CHAIN
        if first not in allowed:
            raise SafetyError(f"'{first}' statements are not allowed (read-only allowlist)")
    bad = FORBIDDEN_WORDS.search(code)
    if bad:
        raise SafetyError(f"forbidden keyword '{bad.group(1).upper()}'")


# --------------------------------------------------------------------------------------------
# Query files and placeholders
# --------------------------------------------------------------------------------------------
def load_parts(queries_dir: pathlib.Path = QUERIES_DIR) -> dict[str, dict]:
    """Map part ids ('02', '05A', '09B2') to {'sql', 'title', 'file'}."""
    parts = {}
    for f in sorted(queries_dir.glob("[0-9][0-9]_*.sql")):
        prefix, text = f.name[:2], f.read_text()
        matches = list(LABEL_RE.finditer(text))
        if not matches:
            parts[prefix] = {"sql": text, "title": f.stem, "file": f.name}
            continue
        for k, m in enumerate(matches):
            end = matches[k + 1].start() if k + 1 < len(matches) else len(text)
            parts[prefix + m.group(1)] = {
                "sql": text[m.end():end], "title": m.group(2).strip(), "file": f.name,
            }
    return parts


def placeholders(sql: str) -> set[str]:
    """Placeholder names used in code or string literals (not in comments or $$ strings)."""
    return {m.group(1) for kind, text in _scan(sql) if kind in ("code", "string")
            for m in PLACEHOLDER_RE.finditer(text)}


def fill(sql: str, values: dict[str, str]) -> str:
    """Replace $PLACEHOLDERS in code and string literals; refuse unfilled ones."""
    missing = sorted(placeholders(sql) - set(values))
    if missing:
        raise ValueError("missing --set for: " + ", ".join("$" + m for m in missing))
    out = []
    for kind, text in _scan(sql):
        if kind in ("code", "string"):
            text = PLACEHOLDER_RE.sub(lambda m: values[m.group(1)], text)
        out.append(text)
    return "".join(out)


def resolve_values(pairs: list[str]) -> dict[str, str]:
    values = dict(DEFAULTS)
    for pair in pairs:
        if "=" not in pair:
            raise ValueError(f"--set expects KEY=VALUE, got {pair!r}")
        key, val = pair.split("=", 1)
        values[key.strip().upper()] = val.strip()
    values.setdefault("QH_DAYS", values["LOOKBACK_DAYS"])
    for key, val in values.items():
        if any(tok in val for tok in (";", "--", "/*")):
            raise ValueError(f"{key}: value may not contain ';', '--' or '/*'")
        if key in INT_PARAMS and not re.fullmatch(r"\d+", val):
            raise ValueError(f"{key}: expected a whole number, got {val!r}")
        if key in QUOTED_PARAMS and "'" in val:
            raise ValueError(f"{key}: value may not contain a single quote")
    return values


# --------------------------------------------------------------------------------------------
# Output
# --------------------------------------------------------------------------------------------
def compact(v, max_str: int = 400):
    if v is None or isinstance(v, bool):
        return v
    if isinstance(v, decimal.Decimal):
        v = int(v) if v == v.to_integral_value() and abs(v) < 2**63 else float(v)
    if isinstance(v, int):
        return v
    if isinstance(v, float):
        if math.isnan(v) or math.isinf(v):
            return None
        return round(v, 1) if abs(v) >= 100 else float(f"{v:.4g}")
    if isinstance(v, dt.datetime):
        return v.isoformat(timespec="seconds")
    if isinstance(v, (dt.date, dt.time)):
        return v.isoformat()
    if isinstance(v, (bytes, bytearray)):
        return v.hex()[:64]
    if isinstance(v, (list, dict)):
        v = json.dumps(v, default=str)
    v = str(v)
    return v if len(v) <= max_str else v[:max_str] + "…"


def shape_result(columns: list[str], rows: list, max_rows: int, keep_empty: bool) -> dict:
    truncated = len(rows) > max_rows
    rows = [[compact(x) for x in r] for r in rows[:max_rows]]
    if rows and not keep_empty:
        keep = [k for k in range(len(columns)) if any(r[k] is not None for r in rows)]
        dropped = [columns[k] for k in range(len(columns)) if k not in keep]
        columns = [columns[k] for k in keep]
        rows = [[r[k] for k in keep] for r in rows]
    else:
        dropped = []
    out = {"rows": len(rows), "truncated": truncated, "columns": columns, "data": rows}
    if dropped:
        out["all_null_columns_dropped"] = dropped
    return out


def reads_of(stmt: str) -> list[str]:
    """Usage views a statement reads (or the SHOW command), for labeling results and errors."""
    code = code_only(stmt)
    views = sorted({m.group(1).upper() for m in VIEW_RE.finditer(code)})
    if not views and code.split():
        words = code.split()
        if words[0].upper() == "SHOW":
            views = [" ".join(w.upper() for w in words[:2])]
    return views


def one_line_error(e: Exception) -> str:
    """The whole error message on one line: Snowflake puts the useful part after the first line."""
    return " ".join(str(e).split())[:500]


def print_table(rec: dict, out=None) -> None:
    out = out or sys.stdout
    head = f"== {rec['part']}" + (f" #{rec['stmt']}" if rec.get("stmt", 1) > 1 else "")
    if rec.get("reads"):
        head += f"  [{', '.join(rec['reads'])}]"
    if not rec["ok"]:
        print(f"{head}  ERROR {rec.get('errno', '')}: {rec['error']}\n", file=out)
        return
    print(f"{head}  ({rec['rows']} rows{', truncated' if rec['truncated'] else ''}, {rec['elapsed_s']} s)", file=out)
    cols, data = rec["columns"], rec["data"]
    widths = [min(40, max([len(str(c))] + [len(str(r[k])) for r in data])) for k, c in enumerate(cols)]
    print("  ".join(str(c)[:w].ljust(w) for c, w in zip(cols, widths)), file=out)
    for r in data:
        print("  ".join(str(x)[:w].ljust(w) for x, w in zip(r, widths)), file=out)
    print(file=out)


@contextlib.contextmanager
def stdout_reserved_for_records():
    """Yield a stream for our JSON records while everything else that writes to stdout goes to stderr.

    The connector's native core prints SSO messages ("Initiating login request...") straight to file
    descriptor 1, which Python-level redirection can't catch. So fd 1 is pointed at stderr for the
    session, and records go to a saved copy of the original stdout.
    """
    import io
    import os
    py_out = sys.stdout
    try:
        fd = py_out.fileno()
        err_fd = sys.stderr.fileno()
    except (AttributeError, ValueError, io.UnsupportedOperation):
        fd = None  # stdout isn't a real file (e.g. captured in tests): Python-level redirect only
    if fd is None:
        with contextlib.redirect_stdout(sys.stderr):
            yield py_out
        return
    py_out.flush()
    saved = os.dup(fd)
    out = os.fdopen(os.dup(saved), "w", encoding="utf-8", buffering=1)
    os.dup2(err_fd, fd)
    try:
        with contextlib.redirect_stdout(sys.stderr):
            yield out
    finally:
        out.flush()
        sys.stderr.flush()
        os.dup2(saved, fd)
        os.close(saved)
        out.close()


def snow_cli_python() -> str | None:
    """Path to the Python bundled with the Snowflake CLI (Homebrew/pipx installs), if it has the connector."""
    import os
    import shutil
    snow = shutil.which("snow")
    if not snow:
        return None
    candidate = os.path.join(os.path.dirname(os.path.realpath(snow)), "python")
    return candidate if os.path.exists(candidate) else None


# --------------------------------------------------------------------------------------------
# Main
# --------------------------------------------------------------------------------------------
def build_batch(args, parts: dict) -> list[tuple[str, str]]:
    """Return [(part_id, filled_statement), ...] after placeholder and safety checks."""
    values = resolve_values(args.set or [])
    batch = []
    for spec in args.parts:
        m = PART_RE.match(spec.strip())
        if not m:
            raise ValueError(f"bad part id {spec!r} (use e.g. 02, 05A, 09B2)")
        pid = m.group(1) + (m.group(2) or "").upper()
        if pid not in parts:
            labels = sorted(p for p in parts if p.startswith(m.group(1)))
            raise ValueError(f"unknown part {spec!r}; available: {', '.join(labels) or 'none'}")
        for stmt in split_statements(fill(parts[pid]["sql"], values)):
            batch.append((pid, stmt))
    for k, sql in enumerate(args.sql or []):
        for stmt in split_statements(sql):
            batch.append((f"sql{k + 1}", stmt))
    for pid, stmt in batch:
        try:
            check_read_only(stmt)
        except SafetyError as e:
            raise SafetyError(f"{pid}: {e}") from None
    return batch


def run(args) -> int:
    parts = load_parts()
    if args.list:
        for pid, p in parts.items():
            used = sorted(placeholders(p["sql"]))
            print(f"{pid:<5} {p['title'][:90]}" + (f"   [{' '.join('$' + u for u in used)}]" if used else ""))
        return 0
    try:
        batch = build_batch(args, parts)
    except (ValueError, SafetyError) as e:
        print(json.dumps({"ok": False, "error": str(e)}), file=sys.stderr)
        return 2
    if not batch:
        print("nothing to run: give part ids (e.g. 02 05A) or --sql", file=sys.stderr)
        return 2
    if args.print:
        for pid, stmt in batch:
            print(f"-- {pid}\n{stmt};\n")
        return 0

    try:
        import snowflake.connector
        from snowflake.connector import errors as sf_errors
    except ImportError:
        hint = snow_cli_python()
        print("snowflake-connector-python is not installed for this Python. "
              + (f"The Snowflake CLI's bundled Python has it: run `{hint} {sys.argv[0]} ...`. " if hint else "")
              + "Or: `pip install snowflake-connector-python`, or "
                "`uv run --with snowflake-connector-python python3 sfrun.py ...`.", file=sys.stderr)
        return 3

    part_timeouts = dict(PART_TIMEOUTS)
    for spec in args.part_timeout or []:
        pid, _, secs = spec.partition("=")
        if not secs.isdigit():
            print(json.dumps({"ok": False, "error": f"--part-timeout expects PART=SECONDS, got {spec!r}"}))
            return 2
        part_timeouts[pid.strip().upper()] = int(secs)

    # stdout carries only our JSON lines: anything the connector prints (SSO "Initiating login
    # request... / Going to open: ..." messages, from Python or its native core) goes to stderr.
    with stdout_reserved_for_records() as out:
        def emit(obj) -> None:
            if args.format == "table" and "part" in obj:
                print_table(obj, out)
            else:
                print(json.dumps(obj, ensure_ascii=False, default=str), file=out, flush=True)

        try:
            conn = snowflake.connector.connect(
                connection_name=args.connection,
                session_parameters={"QUERY_TAG": QUERY_TAG, "STATEMENT_TIMEOUT_IN_SECONDS": args.timeout},
            )
        except Exception as e:  # auth, network, missing connection name, ...
            emit({"ok": False, "error": f"could not connect with '{args.connection}': {one_line_error(e)}"})
            return 3
        started, ok, failed = time.time(), 0, 0
        try:
            cur = conn.cursor()
            if args.personal_user:
                cur.execute("USE SECONDARY ROLES NONE")  # fixed statement: only removes privileges
            current_timeout = args.timeout
            stmt_no: dict[str, int] = {}
            for pid, stmt in batch:
                stmt_no[pid] = stmt_no.get(pid, 0) + 1
                rec = {"part": pid, "stmt": stmt_no[pid], "reads": reads_of(stmt)}
                t0 = time.time()
                try:
                    wanted = part_timeouts.get(pid, args.timeout)
                    if wanted != current_timeout:  # fixed statement with an integer: the runner's own timeout
                        cur.execute(f"ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = {int(wanted)}")
                        current_timeout = wanted
                    cur.execute(stmt)
                    cols = [d[0].lower() for d in (cur.description or [])]
                    rows = cur.fetchmany(args.max_rows + 1) if cols else []
                    rec.update({"ok": True, "elapsed_s": round(time.time() - t0, 1), "query_id": cur.sfqid})
                    rec.update(shape_result(cols, rows, args.max_rows, args.keep_empty))
                    ok += 1
                except sf_errors.Error as e:
                    rec.update({"ok": False, "elapsed_s": round(time.time() - t0, 1),
                                "errno": getattr(e, "errno", None), "error": one_line_error(e)})
                    if pid in part_timeouts:
                        rec["timeout_s"] = part_timeouts[pid]
                    failed += 1
                emit(rec)
        finally:
            conn.close()
        elapsed = time.time() - started
        emit({"summary": {"statements": ok + failed, "ok": ok, "failed": failed,
                          "elapsed_s": round(elapsed, 1),
                          "est_credits": round(elapsed / 3600 * args.credits_per_hour, 3)}})
    return 0 if failed == 0 else 1


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("parts", nargs="*", help="query parts to run, e.g. 00A 02 05A 09B2")
    ap.add_argument("-c", "--connection", default="costsleuth", help="connection name (default: costsleuth)")
    ap.add_argument("--set", action="append", metavar="KEY=VALUE", help="placeholder value, e.g. LOOKBACK_DAYS=30")
    ap.add_argument("--sql", action="append", help="ad-hoc read-only statement (checked like the files)")
    ap.add_argument("--personal-user", action="store_true",
                    help="run USE SECONDARY ROLES NONE first (setup.md 'own user' alternative)")
    ap.add_argument("--timeout", type=int, default=300, help="per-statement timeout in seconds (default 300)")
    ap.add_argument("--part-timeout", action="append", metavar="PART=SECONDS",
                    help="timeout for one part, e.g. 04B=600 (00B is always 60 unless overridden)")
    ap.add_argument("--max-rows", type=int, default=100, help="rows returned per statement (default 100)")
    ap.add_argument("--keep-empty", action="store_true", help="keep columns that are NULL in every row")
    ap.add_argument("--credits-per-hour", type=float, default=1.0,
                    help="warehouse rate for the cost estimate in the summary (X-Small = 1)")
    ap.add_argument("--format", choices=["json", "table"], default="json")
    ap.add_argument("--list", action="store_true", help="list query parts and their placeholders")
    ap.add_argument("--print", action="store_true", help="print the filled, checked SQL without running it")
    return run(ap.parse_args(argv))


if __name__ == "__main__":
    sys.exit(main())
