"""Offline tests for the Snowflake runner (no Snowflake account needed).

Run: python3 -m unittest discover -s tests/snowflake -v
"""
import contextlib
import importlib.util
import io
import json
import pathlib
import sys
import types
import unittest

ROOT = pathlib.Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
    "sfrun", ROOT / "skills/costsleuth/platforms/snowflake/scripts/sfrun.py")
sfrun = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sfrun)

# Sample values for every placeholder the query files use.
SAMPLES = [
    "LOOKBACK_DAYS=30", "QH_DAYS=7", "WAREHOUSE_NAME=BI_WH", "CURRENT_AUTO_SUSPEND_S=600",
    "ROLE_NAME=COSTSLEUTH_RO", "MODEL_IDENTIFIER=model.proj.fct_orders",
    "TABLE_NAMES='DB.SCH.T1', 'DB.SCH.T2'", "QUERY_IDS='01b2-0001', '01b2-0002'",
    "MIN_START=2026-11-28 00:00:00", "MAX_START=2026-11-29 23:59:59",
    "EXCLUDE_USERS='OPTIMIZER_SVC'", "QH_FILTER=warehouse_name IN ('BI_WH')",
    "ADAPTIVE_WAREHOUSES='ADAPT_WH'", "TAG_KEY=accountId",
]


class SplitAndCheck(unittest.TestCase):
    def test_split_respects_strings_comments_and_dollar_quotes(self):
        sql = "SELECT ';' AS a; -- c;\nSELECT $$x;y$$ AS b; /* ; */ SELECT \"we;ird\" FROM t;"
        self.assertEqual(len(sfrun.split_statements(sql)), 3)

    def test_comment_only_tail_is_dropped(self):
        self.assertEqual(len(sfrun.split_statements("SELECT 1;\n-- trailing note\n")), 1)

    def test_allows_read_only(self):
        for ok in [
            "SELECT 'DELETE FROM t' AS s FROM x",
            "WITH a AS (SELECT 1) SELECT * FROM a",
            "SHOW WAREHOUSES",
            "SHOW WAREHOUSES ->> SELECT \"name\" FROM $1",
            "DESCRIBE TABLE x",
            "SELECT REGEXP_REPLACE(q, $$'[^']*'$$, $$'?'$$) FROM t",
            "SELECT created, deleted, credits_used, last_altered FROM t ORDER BY 1 DESC",
            "SELECT GET(TRY_PARSE_JSON(query_tag), 'accountId')::STRING FROM t",
            "SELECT INSERT('abc', 1, 1, 'x')",
        ]:
            sfrun.check_read_only(ok)

    def test_rejects_anything_else(self):
        for bad in [
            "INSERT INTO t VALUES (1)",
            "SELECT 1; DROP TABLE t",
            "CALL my_proc()",
            "SELECT SYSTEM$CANCEL_QUERY('x')",
            "WITH a AS (SELECT 1) DELETE FROM t",
            "SHOW TABLES ->> DROP TABLE x",
            "ALTER WAREHOUSE w SET AUTO_SUSPEND = 60",
            "USE ROLE ACCOUNTADMIN",
            "EXPLAIN SELECT 1 ->> SELECT 1",
            "CREATE TABLE t AS SELECT 1",
            "GET @my_stage file:///tmp/",
            "WITH a AS (SELECT 1) INSERT INTO t SELECT * FROM a",
            "SELECT 1 FROM t WHERE x IN (SELECT 1) UNION SELECT 2 ->> DELETE FROM t",
        ]:
            with self.assertRaises(sfrun.SafetyError, msg=bad):
                sfrun.check_read_only(bad)


class Placeholders(unittest.TestCase):
    def test_fill_and_missing(self):
        sql = "SELECT * FROM v WHERE d >= DATEADD('day', -$LOOKBACK_DAYS, x) AND w = '$WAREHOUSE_NAME'"
        values = sfrun.resolve_values(["WAREHOUSE_NAME=BI_WH"])
        out = sfrun.fill(sql, values)
        self.assertIn("-30", out)
        self.assertIn("'BI_WH'", out)
        with self.assertRaises(ValueError):
            sfrun.fill("SELECT $NOT_SET", values)

    def test_comments_dollar_strings_and_flow_refs_untouched(self):
        values = sfrun.resolve_values([])
        sql = "-- uses $WAREHOUSE_NAME\nSELECT $$\\s+$$, x FROM $1"
        self.assertEqual(sfrun.fill(sql, values), sql)

    def test_qh_days_defaults_to_lookback(self):
        self.assertEqual(sfrun.resolve_values(["LOOKBACK_DAYS=14"])["QH_DAYS"], "14")

    def test_value_validation(self):
        for bad in (["LOOKBACK_DAYS=30 OR 1=1"], ["WAREHOUSE_NAME=x' OR '1"], ["QH_FILTER=TRUE; DROP TABLE t"],
                    ["QH_FILTER=TRUE -- x"]):
            with self.assertRaises(ValueError, msg=bad):
                sfrun.resolve_values(bad)


class QueryFiles(unittest.TestCase):
    def test_every_part_fills_and_passes_the_allowlist(self):
        parts = sfrun.load_parts()
        self.assertGreater(len(parts), 40)
        values = sfrun.resolve_values(SAMPLES)
        for pid, part in parts.items():
            with self.subTest(part=pid):
                stmts = sfrun.split_statements(sfrun.fill(part["sql"], values))
                self.assertTrue(stmts)
                for s in stmts:
                    sfrun.check_read_only(s)
                    self.assertNotRegex(sfrun.code_only(s), r"(?<!\$)\$[A-Z][A-Z_]")

    def test_every_part_has_a_title(self):
        for pid, part in sfrun.load_parts().items():
            self.assertTrue(part["title"], pid)


class Compact(unittest.TestCase):
    def test_numbers_and_strings(self):
        import datetime as dt
        import decimal
        self.assertEqual(sfrun.compact(decimal.Decimal("12")), 12)
        self.assertEqual(sfrun.compact(1288.4321), 1288.4)
        self.assertEqual(sfrun.compact(0.000123456), 0.0001235)
        self.assertIsNone(sfrun.compact(float("nan")))
        self.assertEqual(sfrun.compact(dt.datetime(2026, 11, 30, 8, 5, 3, 999)), "2026-11-30T08:05:03")
        self.assertTrue(sfrun.compact("x" * 1000).endswith("…"))

    def test_drop_all_null_columns(self):
        out = sfrun.shape_result(["a", "b"], [(1, None), (2, None)], 100, keep_empty=False)
        self.assertEqual(out["columns"], ["a"])
        self.assertEqual(out["all_null_columns_dropped"], ["b"])


# ------------------------------------------------------------------ fake connector
class FakeError(Exception):
    def __init__(self, msg, errno=0):
        super().__init__(msg)
        self.errno = errno


class FakeCursor:
    def __init__(self, log):
        self.log, self.description, self._rows, self.sfqid = log, None, [], None

    def execute(self, sql):
        self.log.append(sql)
        self.sfqid = f"q{len(self.log)}"
        if "FAILME" in sql:
            raise FakeError("002003 (42S02): SQL compilation error:\nObject 'FAILME' does not exist or not authorized.", 2003)
        self.description = [("COL_A",), ("COL_B",)]
        self._rows = [(1, 2.5), (2, None)]
        return self

    def fetchmany(self, n):
        return self._rows[:n]


class FakeConn:
    def __init__(self, log, kwargs):
        self.log, self.kwargs, self.closed = log, kwargs, False

    def cursor(self):
        return FakeCursor(self.log)

    def close(self):
        self.closed = True


def install_fake_connector(log, captured):
    sf = types.ModuleType("snowflake")
    conn_mod = types.ModuleType("snowflake.connector")
    err_mod = types.ModuleType("snowflake.connector.errors")
    err_mod.Error = FakeError

    def connect(**kwargs):
        captured.update(kwargs)
        # what the real connector does for externalbrowser SSO: plain print() to stdout
        print("Initiating login request with your identity provider. A browser window should have opened.")
        print("Going to open: https://example.invalid/sso?x=1 to authenticate...")
        return FakeConn(log, kwargs)

    conn_mod.connect, conn_mod.errors = connect, err_mod
    sf.connector = conn_mod
    sys.modules.update({"snowflake": sf, "snowflake.connector": conn_mod, "snowflake.connector.errors": err_mod})


class RunnerWithFakeConnector(unittest.TestCase):
    def setUp(self):
        self._saved = {k: sys.modules.get(k) for k in ("snowflake", "snowflake.connector", "snowflake.connector.errors")}
        self.log, self.captured = [], {}
        install_fake_connector(self.log, self.captured)

    def tearDown(self):
        for k, v in self._saved.items():
            if v is None:
                sys.modules.pop(k, None)
            else:
                sys.modules[k] = v

    def run_main(self, argv):
        buf, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(err):
            code = sfrun.main(argv)
        self.stderr = err.getvalue()
        # every stdout line must be JSON: connector chatter (SSO messages) belongs on stderr
        return code, [json.loads(l) for l in buf.getvalue().splitlines() if l.strip()]

    def test_connector_messages_go_to_stderr(self):
        code, out = self.run_main(["--sql", "SELECT 1"])
        self.assertEqual(code, 0)
        self.assertIn("Initiating login request", self.stderr)
        self.assertTrue(all(isinstance(o, dict) for o in out))

    def test_full_error_on_one_line_and_reads_label(self):
        _, out = self.run_main(["--sql", "SELECT 1 FROM SNOWFLAKE.ACCOUNT_USAGE.FAILME LIMIT 0"])
        rec = out[0]
        self.assertFalse(rec["ok"])
        self.assertIn("does not exist or not authorized", rec["error"])
        self.assertNotIn("\n", rec["error"])
        self.assertEqual(rec["reads"], ["FAILME"])

    def test_grants_check_gets_its_own_timeout_inside_a_batch(self):
        code, out = self.run_main(["--timeout", "300", "--set", "ROLE_NAME=COSTSLEUTH_RO", "00A", "00B", "00C"])
        self.assertEqual(code, 0)
        i_show = next(i for i, s in enumerate(self.log) if "SHOW GRANTS TO ROLE COSTSLEUTH_RO" in s)
        self.assertEqual(self.log[i_show - 1], "ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 60")
        self.assertEqual(self.log[i_show + 1], "ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 300")
        rec_c = next(o for o in out if o.get("part") == "00C")
        self.assertEqual(rec_c["reads"], ["QUERY_HISTORY", "WAREHOUSE_METERING_HISTORY"])

    def test_part_timeout_option(self):
        self.run_main(["--part-timeout", "02A=900", "02A"])
        self.assertIn("ALTER SESSION SET STATEMENT_TIMEOUT_IN_SECONDS = 900", self.log)

    def test_probe_records_name_their_view(self):
        _, out = self.run_main(["00F"])
        reads = [o["reads"] for o in out if o.get("part") == "00F"]
        self.assertIn(["TABLES"], reads)
        self.assertIn(["SESSIONS"], reads)

    def test_batch_runs_in_one_session_and_continues_after_errors(self):
        code, out = self.run_main(["--personal-user", "--timeout", "120", "00A",
                                   "--sql", "SELECT 1 FROM FAILME", "--sql", "SELECT 2"])
        self.assertEqual(code, 1)
        self.assertEqual(self.log[0], "USE SECONDARY ROLES NONE")
        self.assertEqual(self.captured["connection_name"], "costsleuth")
        self.assertEqual(self.captured["session_parameters"],
                         {"QUERY_TAG": "costsleuth", "STATEMENT_TIMEOUT_IN_SECONDS": 120})
        results = [o for o in out if "part" in o]
        self.assertEqual([r["ok"] for r in results], [True, False, True])
        self.assertEqual(results[0]["columns"], ["col_a", "col_b"])
        self.assertEqual(results[1]["errno"], 2003)
        self.assertEqual(out[-1]["summary"]["failed"], 1)

    def test_unsafe_sql_is_refused_before_connecting(self):
        code, _ = self.run_main(["--sql", "DELETE FROM t"])
        self.assertEqual(code, 2)
        self.assertEqual(self.log, [])
        self.assertEqual(self.captured, {})

    def test_missing_placeholder_is_refused_before_connecting(self):
        code, _ = self.run_main(["04A"])  # needs $WAREHOUSE_NAME
        self.assertEqual(code, 2)
        self.assertEqual(self.captured, {})


class NativeStdoutWrites(unittest.TestCase):
    """The real connector's native core writes SSO messages straight to file descriptor 1, which
    Python-level redirection can't catch. Run the runner in a subprocess with a fake connector that
    does exactly that, and check stdout still carries only JSON."""

    def test_fd_level_writes_go_to_stderr(self):
        import os
        import subprocess
        import tempfile
        with tempfile.TemporaryDirectory() as tmp:
            pkg = pathlib.Path(tmp, "snowflake", "connector")
            pkg.mkdir(parents=True)
            pathlib.Path(tmp, "snowflake", "__init__.py").write_text("")
            (pkg / "errors.py").write_text("class Error(Exception):\n    errno = 0\n")
            (pkg / "__init__.py").write_text(
                "import os\nfrom . import errors\n"
                "class _Cur:\n"
                "    description = [('X',)]\n    sfqid = 'q1'\n"
                "    def execute(self, sql):\n        os.write(1, b'native: running query\\n')\n        return self\n"
                "    def fetchmany(self, n):\n        return [(1,)]\n"
                "class _Conn:\n"
                "    def cursor(self):\n        return _Cur()\n"
                "    def close(self):\n        pass\n"
                "def connect(**kw):\n"
                "    os.write(1, b'Initiating login request with your identity provider.\\n')\n"
                "    print('Going to open: https://example.invalid to authenticate...')\n"
                "    return _Conn()\n")
            env = dict(os.environ, PYTHONPATH=tmp)
            proc = subprocess.run(
                [sys.executable, str(ROOT / "skills/costsleuth/platforms/snowflake/scripts/sfrun.py"),
                 "--sql", "SELECT 1", "--sql", "SELECT 2"],
                capture_output=True, text=True, env=env, timeout=60)
        self.assertEqual(proc.returncode, 0, proc.stderr)
        lines = [l for l in proc.stdout.splitlines() if l.strip()]
        self.assertEqual(len(lines), 3)  # two records and the summary, nothing else
        for line in lines:
            json.loads(line)
        self.assertIn("Initiating login request", proc.stderr)
        self.assertIn("Going to open", proc.stderr)
        self.assertIn("native: running query", proc.stderr)


if __name__ == "__main__":
    unittest.main()
