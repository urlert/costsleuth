"""Tests for the Spark event-log reader.

The fixtures are real event logs from tests/spark/seed_jobs.py (Spark 4.3 rolling zstd folders and
Spark 3.5 single files, gzipped here). Synthetic logs cover what local mode can't produce: several
executors, lost executors and production-sized timings.

Run: python3 -m unittest discover -s tests/spark -v
"""
import contextlib
import gzip
import importlib.util
import io
import json
import pathlib
import shutil
import tempfile
import unittest
import zipfile

ROOT = pathlib.Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location("sparklog", ROOT / "skills/costsleuth/platforms/spark/scripts/sparklog.py")
sparklog = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(sparklog)

FIX = ROOT / "tests/spark/fixtures"
INEFFICIENT = {"4.3": FIX / "spark43-inefficient", "3.5": FIX / "spark35-inefficient.gz"}
CLEAN = {"4.3": FIX / "spark43-clean", "3.5": FIX / "spark35-clean.gz"}
PLANTED = ["alice.planted@example.com", "tok-planted-7f3a9"]
LOW = ["--min-seconds", "0.1", "--min-spill-gb", "0.001", "--min-scan-gb", "0", "--min-files", "100",
       "--min-idle-core-h", "0"]


def zstd_available() -> bool:
    try:
        from compression import zstd  # noqa: F401
        return True
    except ImportError:
        pass
    try:
        import zstandard  # noqa: F401
        return True
    except ImportError:
        return shutil.which("zstd") is not None


def versions():
    return ["4.3", "3.5"] if zstd_available() else ["3.5"]


def run(*argv) -> tuple[int, str, str]:
    out, err = io.StringIO(), io.StringIO()
    with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
        code = sparklog.main([str(a) for a in argv])
    return code, out.getvalue(), err.getvalue()


def run_json(*argv) -> dict:
    code, out, err = run(*argv)
    assert code == 0, err
    return json.loads(out)


# ------------------------------------------------------------------------------ synthetic logs
def ev(name, **kw):
    return {"Event": name, **kw}


def task_end(stage, index, launch, dur_ms, executor="1", input_b=0, spill=0, reason=None):
    return ev("SparkListenerTaskEnd", **{
        "Stage ID": stage, "Stage Attempt ID": 0, "Task Type": "ResultTask",
        "Task End Reason": reason or {"Reason": "Success"},
        "Task Info": {"Task ID": stage * 10000 + index, "Index": index, "Attempt": 0, "Launch Time": launch,
                      "Executor ID": executor, "Host": "h", "Locality": "NODE_LOCAL", "Speculative": False,
                      "Finish Time": launch + dur_ms, "Failed": reason is not None, "Killed": False},
        "Task Metrics": {"Executor Run Time": dur_ms, "JVM GC Time": 0, "Result Size": 1000,
                         "Memory Bytes Spilled": spill * 4, "Disk Bytes Spilled": spill,
                         "Input Metrics": {"Bytes Read": input_b, "Records Read": 1},
                         "Output Metrics": {"Bytes Written": 0}, "Shuffle Read Metrics": {},
                         "Shuffle Write Metrics": {}}})


def synthetic_cluster_app() -> list[dict]:
    """Two 8-core executors for 1,000 s; one skewed stage; one executor killed for memory."""
    t0 = 1_700_000_000_000
    events = [
        ev("SparkListenerLogStart", **{"Spark Version": "3.5.1"}),
        ev("SparkListenerApplicationStart", **{"App Name": "nightly_orders", "App ID": "application_1_0001",
                                                "Timestamp": t0, "User": "etl"}),
        ev("SparkListenerEnvironmentUpdate", **{"Spark Properties": [
            ["spark.master", "yarn"], ["spark.executor.cores", "8"], ["spark.dynamicAllocation.enabled", "false"],
            ["spark.hadoop.fs.s3a.secret.key", "SUPERSECRETKEY"], ["spark.sql.shuffle.partitions", "200"]]}),
        ev("SparkListenerExecutorAdded", **{"Timestamp": t0 + 10_000, "Executor ID": "1",
                                             "Executor Info": {"Host": "h1", "Total Cores": 8}}),
        ev("SparkListenerExecutorAdded", **{"Timestamp": t0 + 10_000, "Executor ID": "2",
                                             "Executor Info": {"Host": "h2", "Total Cores": 8}}),
        ev("SparkListenerJobStart", **{"Job ID": 0, "Submission Time": t0 + 20_000, "Stage IDs": [0],
                                        "Stage Infos": [], "Properties": {"spark.job.description": "load orders"}}),
        ev("SparkListenerStageSubmitted", **{"Stage Info": {"Stage ID": 0, "Stage Attempt ID": 0,
                                                             "Stage Name": "save at Orders.scala:42",
                                                             "Number of Tasks": 101, "RDD Info": [],
                                                             "Parent IDs": [], "Submission Time": t0 + 20_000,
                                                             "Details": "com.acme.Orders.run(Orders.scala:42)"},
                                              "Properties": {}}),
    ]
    for i in range(100):  # 100 tasks of 10 s reading 100 MB each, on 16 cores
        events.append(task_end(0, i, t0 + 20_000 + (i // 16) * 10_000, 10_000, executor=str(1 + i % 2),
                               input_b=100_000_000))
    events.append(task_end(0, 100, t0 + 20_000, 600_000, executor="1", input_b=5_000_000_000, spill=3_000_000_000))
    events += [
        ev("SparkListenerStageCompleted", **{"Stage Info": {"Stage ID": 0, "Stage Attempt ID": 0,
                                                             "Stage Name": "save at Orders.scala:42",
                                                             "Number of Tasks": 101, "Submission Time": t0 + 20_000,
                                                             "Completion Time": t0 + 620_000, "Accumulables": []}}),
        ev("SparkListenerJobEnd", **{"Job ID": 0, "Completion Time": t0 + 620_000,
                                      "Job Result": {"Result": "JobSucceeded"}}),
        ev("SparkListenerExecutorRemoved", **{"Timestamp": t0 + 700_000, "Executor ID": "2", "Removed Reason":
                                               "Container killed by YARN for exceeding physical memory limits. "
                                               "9.1 GB of 9 GB physical memory used. Consider boosting "
                                               "spark.executor.memoryOverhead."}),
        ev("SparkListenerApplicationEnd", **{"Timestamp": t0 + 1_000_000}),
    ]
    return events


def write_log(events, path: pathlib.Path, extra_lines=()):
    path.write_text("\n".join([json.dumps(e) for e in events] + list(extra_lines)) + "\n")
    return path


# ------------------------------------------------------------------------------------- tests
class Formats(unittest.TestCase):
    def test_all_fixture_formats_parse(self):
        for v in versions():
            app = sparklog.load(str(INEFFICIENT[v]))
            self.assertTrue(app.spark_version.startswith(v), app.spark_version)
            self.assertEqual(app.name, "costsleuth-seed-inefficient")
            self.assertEqual(len(app.jobs), 110)
            self.assertEqual(len(app.sql), 51)
            self.assertEqual(sum(st.failed for st in app.stages.values()), 1)
            self.assertTrue(app.end)

    def test_plain_zip_and_databricks_layouts_match_gzip(self):
        ref = run_json("summary", INEFFICIENT["3.5"])
        with tempfile.TemporaryDirectory() as tmp:
            tmp = pathlib.Path(tmp)
            lines = gzip.decompress(INEFFICIENT["3.5"].read_bytes()).decode().splitlines(keepends=True)
            plain = tmp / "local-1796077525287"
            plain.write_text("".join(lines))
            self.assertEqual(run_json("summary", plain)["work"], ref["work"])
            # Databricks cluster-log layout: an older rolled .gz file, then the live "eventlog".
            dbx = tmp / "dbx" / "eventlog" / "0123-abc_10_0_0_1" / "6789"
            dbx.mkdir(parents=True)
            half = len(lines) // 2
            with gzip.open(dbx / "eventlog-2026-11-30--10-00.gz", "wt") as fh:
                fh.write("".join(lines[:half]))
            (dbx / "eventlog").write_text("".join(lines[half:]))
            self.assertEqual(run_json("summary", dbx)["work"], ref["work"])
            # A zip like the History Server's /api/v1/applications/<id>/logs download.
            zpath = tmp / "logs.zip"
            with zipfile.ZipFile(zpath, "w") as z:
                z.write(plain, "local-1796077525287")
            self.assertEqual(run_json("summary", zpath)["work"], ref["work"])

    @unittest.skipUnless(zstd_available(), "no zstd support")
    def test_rolling_zstd_folder_inside_zip(self):
        with tempfile.TemporaryDirectory() as tmp:
            zpath = pathlib.Path(tmp) / "logs.zip"
            with zipfile.ZipFile(zpath, "w") as z:
                for f in INEFFICIENT["4.3"].iterdir():
                    z.write(f, f"eventlog_v2_local-1796077496654/{f.name}")
            self.assertEqual(run_json("summary", zpath)["app"]["spark"], "4.3.0")

    def test_folder_with_several_logs_needs_app(self):
        code, _, err = run("summary", FIX)
        self.assertEqual(code, 2)
        self.assertIn("--app", err)
        apps = run_json("apps", FIX)["apps"]
        target = next(a for a in apps if a["spark"] == "3.5.10" and "inefficient" in a["name"])
        self.assertEqual(run_json("summary", FIX, "--app", target["app_id"])["app"]["id"], target["app_id"])

    def test_spark_codec_framings_are_refused_with_advice(self):
        with tempfile.TemporaryDirectory() as tmp:
            p = pathlib.Path(tmp) / "app-1.lz4"
            p.write_bytes(b"LZ4Block\x00")
            code, _, err = run("summary", p)
            self.assertEqual(code, 2)
            self.assertIn("spark.eventLog.compression.codec=zstd", err)

    def test_truncated_gzip_and_bad_lines_are_reported_not_fatal(self):
        with tempfile.TemporaryDirectory() as tmp:
            data = INEFFICIENT["3.5"].read_bytes()
            p = pathlib.Path(tmp) / "app.gz"
            p.write_bytes(data[: len(data) // 2])
            out = run_json("summary", p)
            self.assertTrue(any("truncated" in n for n in out["notes"]))
            self.assertFalse(out["app"]["finished"])
            bad = write_log(synthetic_cluster_app(), pathlib.Path(tmp) / "bad", extra_lines=['{"Event":"SparkListenerTaskEnd", broken'])
            self.assertTrue(any("could not be parsed" in n for n in run_json("summary", bad)["notes"]))


class Checks(unittest.TestCase):
    def test_every_pattern_fires_on_the_inefficient_app(self):
        for v in versions():
            checks = run_json("checks", INEFFICIENT[v], *LOW)["checks"]
            found = {c["pattern"] for c in checks}
            self.assertEqual(found, {f"SP{i}" for i in range(1, 11)}, v)
            by = lambda p: [c for c in checks if c["pattern"] == p]  # noqa: E731
            app = sparklog.load(str(INEFFICIENT[v]))
            desc = {s["id"]: s["description"] for s in app.sql.values()}
            self.assertEqual({desc[c["sql"]] for c in by("SP1")}, {"skewed window"}, v)
            self.assertEqual(by("SP1")[0]["check"], "Skewed stage: data skew")
            self.assertEqual({c["description"] for c in by("SP5")}, {"full scan"}, v)   # not "pruned scan"
            self.assertEqual({c["evidence"]["partitions_read"] for c in by("SP5")}, {60})
            self.assertIn("BroadcastNestedLoopJoin", " ".join(c["check"] for c in by("SP6")))
            self.assertTrue(any(c["description"] == "sort-merge join" for c in by("SP6")))
            udf = "ArrowEvalPython" if v == "4.3" else "BatchEvalPython"
            self.assertTrue(any(udf in c["check"] for c in by("SP7")), v)
            self.assertEqual(by("SP8")[0]["evidence"]["largest_gaps"][0]["after_job"], "driver work")
            sp10 = by("SP10")[0]["evidence"]
            self.assertEqual(sp10["failed_tasks"], 1)
            self.assertEqual(sp10["sample_error"], "PythonException: RuntimeError: simulated failure while reading '?'")

    def test_clean_app_has_no_findings_at_default_thresholds(self):
        for v in versions():
            self.assertEqual(run_json("checks", CLEAN[v])["checks"], [], v)

    def test_production_sized_synthetic_app(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = write_log(synthetic_cluster_app(), pathlib.Path(tmp) / "application_1_0001")
            out = run_json("summary", log, "--price-per-core-hour", "0.06")
            checks = {c["pattern"]: c for c in out["checks"]}
            self.assertEqual(checks["SP1"]["check"], "Skewed stage: data skew")
            # 600 s stage; balanced, its 1,600 task-seconds would take 100 s on 16 cores
            self.assertEqual(checks["SP1"]["time_at_stake_s"], 500.0)
            self.assertEqual(checks["SP2"]["evidence"]["spill_disk_gb"], 3.0)
            self.assertEqual(checks["SP9"]["evidence"]["dynamic_allocation"], "false")
            self.assertEqual(out["utilization"]["allocated_core_h"], round(16 * 990 / 3600 - 8 * 300 / 3600, 3))
            self.assertIn("memory", checks["SP10"]["evidence"]["by_kind"])
            self.assertEqual(out["executors"]["removed"], {"memory": 1})
            self.assertEqual(out["cost"]["price_per_core_h"], 0.06)
            self.assertEqual(out["top_jobs"][0]["description"], "load orders")
            self.assertEqual(out["config"]["spark.master"], "yarn")
            stage = run_json("stage", log, "0")
            self.assertEqual(stage["slowest_tasks"][0]["index"], 100)
            self.assertEqual(stage["code"], ["com.acme.Orders.run(Orders.scala:42)"])


class Redaction(unittest.TestCase):
    def every_output(self, log) -> str:
        app = sparklog.load(str(log))
        original = sparklog.load
        sparklog.load = lambda *_a, **_k: app   # parse once; every command below reads the same app
        try:
            outs = [run("summary", log, *LOW)[1], run("checks", log, *LOW)[1], run("sql", log, "--top", "999")[1],
                    run("stages", log, "--top", "999")[1], run("summary", log, "--format", "table")[1]]
            outs += [run("stage", log, f"{sid}.{att}")[1] for sid, att in app.stages]
            outs += [run("sql", log, sid)[1] for sid in app.sql]
        finally:
            sparklog.load = original
        outs.append(run("apps", log)[1])
        return "\n".join(outs)

    def test_planted_literals_never_appear(self):
        for v in versions():
            text = self.every_output(INEFFICIENT[v])
            for secret in PLANTED + ["/Users/", "/home/", "Traceback", "physicalPlanDescription", "== Physical Plan"]:
                self.assertNotIn(secret, text, f"{v}: {secret}")

    def test_configs_outside_the_allowlist_never_appear(self):
        with tempfile.TemporaryDirectory() as tmp:
            log = write_log(synthetic_cluster_app(), pathlib.Path(tmp) / "application_1_0001")
            text = self.every_output(log)
            self.assertNotIn("SUPERSECRETKEY", text)
            self.assertNotIn("fs.s3a", text)

    def test_redact(self):
        r = sparklog.redact
        self.assertEqual(r("WHERE email = 'bob@x.com' AND id = 1234567"), "WHERE email = '?' AND id = ?")
        self.assertEqual(r('value "abc" and carol@example.org'), "value '?' and ?")
        self.assertEqual(r("collect at /home/ci/repo/jobs/etl.py:88"), "collect at …/jobs/etl.py:88")
        self.assertEqual(r("count at Dataset.scala:3615"), "count at Dataset.scala:3615")
        self.assertTrue(r("x" * 500).endswith("…"))

    def test_python_error_line_skips_sqlstate(self):
        desc = "Traceback (most recent call last):\n  File \"/a/b.py\", line 1\nValueError: bad 'x'\n SQLSTATE: 38000"
        self.assertEqual(sparklog.python_error_line(desc), "ValueError: bad 'x'")

    def test_filters_keep_columns_not_values(self):
        self.assertEqual(sparklog.filter_columns("[isnotnull(dt#46), (dt#46 = 2026-01-05)]"), ["dt"])
        self.assertEqual(sparklog.pushed_kinds("[IsNotNull(v), EqualTo(name,Alice), In(k, [1,2])]"),
                         ["IsNotNull(v)", "EqualTo(name)", "In(k)"])


class Helpers(unittest.TestCase):
    def test_union_and_quantiles(self):
        self.assertEqual(sparklog.union_ms([(0, 10), (5, 15), (20, 30)]), 25)
        self.assertEqual(sparklog.quantiles([5, 1, 3, 2, 4], (0, 0.5, 1)), [1, 3, 5])

    def test_classify_removal(self):
        c = sparklog.classify_removal
        self.assertEqual(c("Container killed by YARN for exceeding physical memory limits"), "memory")
        self.assertEqual(c("The executor with id 7 exited with exit code 137 (OOMKilled)"), "memory")
        self.assertEqual(c("Executor decommission: spot instance interruption"), "decommissioned/preempted")
        self.assertEqual(c("Executor heartbeat timed out after 120000 ms"), "heartbeat timeout")
        self.assertEqual(c("Executor killed by driver."), "released by driver")

    def test_bad_stage_id(self):
        code, _, err = run("stage", INEFFICIENT["3.5"], "999")
        self.assertEqual(code, 2)
        self.assertIn("no stage 999", err)


if __name__ == "__main__":
    unittest.main()
