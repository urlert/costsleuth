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
            raise FakeError("002003 (42S02): Object 'FAILME' does not exist or not authorized.", 2003)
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
        buf = io.StringIO()
        with contextlib.redirect_stdout(buf), contextlib.redirect_stderr(io.StringIO()):
            code = sfrun.main(argv)
        return code, [json.loads(l) for l in buf.getvalue().splitlines() if l.strip()]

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


if __name__ == "__main__":
    unittest.main()
