#!/usr/bin/env python3
"""costsleuth event-log reader for Spark.

Reads Spark event logs (the files the Spark History Server reads) and prints compact, redacted
records about where an application's time went: executors and utilization, jobs, stages, task
distributions, SQL operators, failures, and pattern checks SP1-SP10 (see ../patterns.md).

It only reads local files. It never connects to a cluster, never submits or kills anything, and
never prints query plans, literal values, exception details or configs outside an allowlist.

Commands
  sparklog.py apps PATH...                    list the applications under files, folders or .zip files
  sparklog.py summary LOG                     one application: time, executors, top stages, checks
  sparklog.py stages LOG [--top N] [--sort wall|task_time|spill|skew]
  sparklog.py stage LOG STAGE[.ATTEMPT]       task distribution, slowest tasks, failures, operators
  sparklog.py sql LOG [--top N]               SQL executions by duration, with operator flags
  sparklog.py sql LOG EXECUTION_ID            one SQL execution's operators with their metrics
  sparklog.py checks LOG                      pattern checks only (thresholds: see --help)

LOG is an event-log file (plain, .gz or .zstd), a rolling event-log folder (eventlog_v2_*), a
Databricks cluster-log eventlog folder, or a .zip from the History Server's
/api/v1/applications/<app-id>/logs endpoint. Use --app ID when a folder or .zip holds several.

Units: *_s seconds, *_ms milliseconds, *_mb megabytes, *_gb gigabytes (10^6 and 10^9 bytes),
core_h core-hours. at_s is seconds since the application started.

Standard library only (Python 3.9+). Reading .zstd needs Python 3.14+, the `zstandard` package or
the `zstd` command.
"""
from __future__ import annotations

import argparse
import array
import contextlib
import datetime as dt
import gzip
import io
import json
import math
import pathlib
import re
import shutil
import subprocess
import sys
import tempfile
import zipfile

# Configs worth knowing for performance. Nothing else from the environment is ever printed.
CONFIG_ALLOWLIST = (
    "spark.master", "spark.submit.deployMode", "spark.executor.instances", "spark.executor.cores",
    "spark.executor.memory", "spark.executor.memoryOverhead", "spark.executor.memoryOverheadFactor",
    "spark.executor.pyspark.memory", "spark.driver.memory", "spark.driver.cores",
    "spark.driver.maxResultSize", "spark.task.cpus", "spark.default.parallelism",
    "spark.dynamicAllocation.enabled", "spark.dynamicAllocation.minExecutors",
    "spark.dynamicAllocation.maxExecutors", "spark.dynamicAllocation.initialExecutors",
    "spark.dynamicAllocation.executorIdleTimeout", "spark.dynamicAllocation.shuffleTracking.enabled",
    "spark.shuffle.service.enabled", "spark.speculation", "spark.memory.fraction",
    "spark.memory.offHeap.enabled", "spark.memory.offHeap.size", "spark.serializer",
    "spark.sql.shuffle.partitions", "spark.sql.adaptive.enabled",
    "spark.sql.adaptive.coalescePartitions.enabled", "spark.sql.adaptive.advisoryPartitionSizeInBytes",
    "spark.sql.adaptive.skewJoin.enabled", "spark.sql.adaptive.autoBroadcastJoinThreshold",
    "spark.sql.autoBroadcastJoinThreshold", "spark.sql.files.maxPartitionBytes",
    "spark.sql.files.openCostInBytes", "spark.sql.sources.partitionOverwriteMode",
    "spark.sql.execution.arrow.pyspark.enabled", "spark.sql.execution.pythonUDF.arrow.enabled",
    "spark.sql.parquet.compression.codec", "spark.eventLog.rolling.enabled",
    "spark.kubernetes.executor.request.cores", "spark.kubernetes.executor.limit.cores",
    "spark.databricks.clusterUsageTags.sparkVersion", "spark.databricks.clusterUsageTags.clusterNodeType",
    "spark.databricks.clusterUsageTags.driverNodeType", "spark.databricks.clusterUsageTags.clusterWorkers",
    "spark.databricks.clusterUsageTags.clusterMinWorkers", "spark.databricks.clusterUsageTags.clusterMaxWorkers",
    "spark.databricks.photon.enabled", "spark.databricks.delta.optimizeWrite.enabled",
)

HANDLED = {
    "SparkListenerLogStart", "SparkListenerApplicationStart", "SparkListenerApplicationEnd",
    "SparkListenerEnvironmentUpdate", "SparkListenerResourceProfileAdded", "SparkListenerExecutorAdded",
    "SparkListenerExecutorRemoved", "SparkListenerJobStart", "SparkListenerJobEnd",
    "SparkListenerStageSubmitted", "SparkListenerStageCompleted", "SparkListenerTaskEnd",
    "SQLExecutionStart", "SQLAdaptiveExecutionUpdate", "SQLExecutionEnd", "DriverAccumUpdates",
}
APP_ONLY = {"SparkListenerLogStart", "SparkListenerApplicationStart", "SparkListenerApplicationEnd",
            "SparkListenerEnvironmentUpdate", "SparkListenerExecutorAdded", "SparkListenerExecutorRemoved",
            "SparkListenerJobStart", "SparkListenerJobEnd"}
EVENT_RE = re.compile(r'^\{"Event":"([^"]+)"')

# Plan nodes that only wrap others; skipped in operator listings.
PASS_THROUGH = {"InputAdapter", "ColumnarToRow", "RowToColumnar", "ShuffleQueryStage", "BroadcastQueryStage",
                "ResultQueryStage", "TableCacheQueryStage", "AdaptiveSparkPlan", "Project", "ReusedExchange",
                "ReusedSubquery", "WriteFiles"}
PYTHON_OPS = re.compile(r"EvalPython|InPandas|InArrow|Python|Pandas")
TASK_COLS = ("dur", "run", "gc", "in_b", "sr_b", "sw_b", "sp_mem", "sp_disk", "out_b", "res_b", "fetch", "launch")
DEFAULT_THRESHOLDS = {
    "min_seconds": 60.0,     # time at stake before a stage/driver check is reported
    "skew_ratio": 5.0,       # slowest task vs. median
    "min_spill_gb": 1.0,     # disk spill per stage
    "gc_share": 0.15,        # JVM GC time / executor run time
    "tiny_task_ms": 100.0,   # median task duration for "too many tasks"
    "small_file_mb": 32.0,   # average file size for "small files"
    "min_files": 200,        # files read or written before small files matter
    "min_scan_gb": 10.0,     # scan size before a missing partition filter matters
    "broadcast_mb": 200.0,   # sort-merge join side small enough to broadcast
    "utilization": 0.5,      # busy / allocated executor core-time
    "min_idle_core_h": 1.0,  # idle executor core-hours before SP9 is reported
}


class InputError(Exception):
    pass


# ----------------------------------------------------------------------------------- redaction
QUOTED_RE = re.compile(r"'[^'\n]*'|\"[^\"\n]*\"")
EMAIL_RE = re.compile(r"[\w.+-]+@[\w-]+(\.[\w-]+)+")
LONG_NUM_RE = re.compile(r"\b\d{6,}\b")
ABS_PATH_RE = re.compile(r"(?:[A-Za-z]+:/+[^\s/]*)?(/(?:[^\s/:'\"]+/)+?)((?:[^\s/:'\"]+/)?[^\s/:'\"]+\.\w+)")
PY_ERR_RE = re.compile(r"^[A-Za-z_][\w.]*(Error|Exception|Exit|Interrupt|Warning)\b")
COL_RE = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)#\d+L?")
PUSHED_RE = re.compile(r"([A-Za-z]+)\(([^,()]+)")
USER_FRAME_SKIP = re.compile(r"^(org\.apache\.spark|scala\.|java\.|jdk\.|sun\.|py4j\.|com\.databricks\.|"
                             r"io\.netty|org\.apache\.hadoop)")


def short_paths(text: str) -> str:
    """/home/me/repo/jobs/etl.py:88 -> …/jobs/etl.py:88 (keeps the part that finds the code)."""
    return ABS_PATH_RE.sub(lambda m: "…/" + m.group(2), text)


def redact(text, limit: int = 200) -> str:
    """Quoted strings, e-mail addresses and long numbers become '?'; absolute paths are shortened."""
    if not text:
        return ""
    out = QUOTED_RE.sub("'?'", str(text)[: limit * 4])
    out = EMAIL_RE.sub("?", out)
    out = short_paths(out)
    out = LONG_NUM_RE.sub("?", out)
    out = re.sub(r"\s+", " ", out).strip()
    return out if len(out) <= limit else out[:limit] + "…"


def python_error_line(desc: str) -> str:
    """The 'SomeError: message' line of a Python traceback (Spark 4 appends a SQLSTATE line)."""
    lines = [ln.strip() for ln in desc.splitlines() if ln.strip() and not ln.strip().startswith("SQLSTATE")]
    for ln in reversed(lines):
        if PY_ERR_RE.match(ln):
            return ln
    return lines[-1] if lines else ""


def exception_summary(reason: dict) -> str:
    """One redacted line for a task failure: the exception class and its message, never a trace."""
    kind = reason.get("Reason", "")
    if kind == "ExceptionFailure":
        desc = reason.get("Description") or ""
        if "Traceback (most recent call last)" in desc:   # Python worker error
            desc = python_error_line(desc)
        else:
            desc = desc.splitlines()[0] if desc else ""
        cls = (reason.get("Class Name") or "").rsplit(".", 1)[-1]
        return redact(f"{cls}: {desc}" if cls and not desc.startswith(cls) else desc)
    if kind == "ExecutorLostFailure":
        return redact("ExecutorLostFailure: " + str(reason.get("Loss Reason") or ""), 160)
    if kind == "FetchFailed":
        return "FetchFailed: shuffle output lost (executor or node gone)"
    if kind == "TaskKilled":
        return redact("TaskKilled: " + str(reason.get("Kill Reason") or ""), 120)
    return redact(kind, 80)


def classify_removal(reason: str) -> str:
    r = (reason or "").lower()
    if any(k in r for k in ("memory limit", "memoryoverhead", "oomkilled", "exit code 137", "exit code 143",
                            "outofmemory", "out of memory", "-104")):
        return "memory"
    if any(k in r for k in ("decommission", "spot", "preempt", "lost worker", "node lost")):
        return "decommissioned/preempted"
    if "heartbeat" in r:
        return "heartbeat timeout"
    if "killed by driver" in r or "idle" in r or "dynamic allocation" in r:
        return "released by driver"
    return "other"


def filter_columns(expr: str) -> list[str]:
    seen = []
    for c in COL_RE.findall(expr or ""):
        if c not in seen:
            seen.append(c)
    return seen


def pushed_kinds(text: str) -> list[str]:
    """PushedFilters like [IsNotNull(v), EqualTo(k,5)] -> ['IsNotNull(v)', 'EqualTo(k)'] (no values)."""
    out = []
    for kind, col in PUSHED_RE.findall(text or ""):
        item = f"{kind}({col.strip()})"
        if item not in out:
            out.append(item)
    return out[:12]


# -------------------------------------------------------------------------------------- input
def _codec(path: pathlib.Path) -> str:
    name = path.name[:-len(".inprogress")] if path.name.endswith(".inprogress") else path.name
    for ext, codec in ((".zstd", "zstd"), (".zst", "zstd"), (".gz", "gzip"), (".lz4", "lz4"),
                       (".snappy", "snappy"), (".lzf", "lzf")):
        if name.endswith(ext):
            return codec
    return "plain"


def _zstd_text(path: pathlib.Path):
    try:
        from compression import zstd  # Python 3.14+
        return io.TextIOWrapper(zstd.open(path, "rb"), encoding="utf-8", errors="replace"), None
    except ImportError:
        pass
    try:
        import zstandard
        raw = zstandard.ZstdDecompressor().stream_reader(open(path, "rb"), read_across_frames=True)
        return io.TextIOWrapper(raw, encoding="utf-8", errors="replace"), None
    except ImportError:
        pass
    exe = shutil.which("zstd")
    if exe:
        proc = subprocess.Popen([exe, "-dcq", str(path)], stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)
        return io.TextIOWrapper(proc.stdout, encoding="utf-8", errors="replace"), proc
    raise InputError(f"{path.name} is zstd-compressed. Use Python 3.14+, `pip install zstandard`, or install "
                     "the zstd command (e.g. `brew install zstd`, `apt install zstd`).")


def iter_lines(path: pathlib.Path, notes: list):
    codec = _codec(path)
    if codec in ("lz4", "snappy", "lzf"):
        raise InputError(f"{path.name} uses Spark's {codec} framing, which only Spark can read. Ask for the log "
                         "with spark.eventLog.compression.codec=zstd (the default since Spark 3.2), or "
                         "uncompressed.")
    proc = None
    if codec == "gzip":
        fh = io.TextIOWrapper(gzip.open(path, "rb"), encoding="utf-8", errors="replace")
    elif codec == "zstd":
        fh, proc = _zstd_text(path)
    else:
        fh = open(path, encoding="utf-8", errors="replace")
    try:
        try:
            for line in fh:
                yield line
        except (EOFError, OSError, ValueError) as e:  # truncated compressed stream (app still running/crashed)
            notes.append(f"{path.name}: stopped reading at a damaged or truncated block ({type(e).__name__})")
        except Exception as e:  # zstandard/compression.zstd raise their own error types
            if "zstd" not in type(e).__module__.lower() and "zstd" not in type(e).__name__.lower():
                raise
            notes.append(f"{path.name}: stopped reading at a damaged or truncated block ({type(e).__name__})")
    finally:
        fh.close()
        if proc and proc.wait() != 0:
            notes.append(f"{path.name}: zstd reported a damaged or truncated file; read what it could")


ROLLING_RE = re.compile(r"events_(\d+)_")


def log_dir_kind(p: pathlib.Path) -> str | None:
    """'rolling' (Spark's eventlog_v2_* folders), 'databricks' (cluster-log eventlog folders) or None."""
    names = [c.name for c in p.iterdir() if c.is_file()]
    if any(ROLLING_RE.match(n) for n in names):
        return "rolling"
    if any(n.startswith("eventlog") for n in names):
        return "databricks"
    return None


def log_files(log: pathlib.Path) -> list[pathlib.Path]:
    """The files of one application's log, in order."""
    if log.is_file():
        return [log]
    kind = log_dir_kind(log)
    if kind == "rolling":
        parts = [p for p in log.iterdir() if ROLLING_RE.match(p.name)]
        return sorted(parts, key=lambda p: int(ROLLING_RE.match(p.name).group(1)))
    if kind == "databricks":  # rolled eventlog-<date>.gz files, then the live "eventlog"
        parts = [p for p in log.iterdir() if p.is_file() and p.name.startswith("eventlog")]
        return sorted(parts, key=lambda p: (p.name == "eventlog", p.name))
    raise InputError(f"{log} is a folder but not one application's event log; run `apps` on it")


def is_log_candidate(p: pathlib.Path) -> bool:
    n = p.name
    return not (n.startswith(".") or n.endswith(".crc") or n.startswith("appstatus_") or n.endswith(".zip"))


def discover(paths: list[str], depth: int = 3) -> list[pathlib.Path]:
    found = []

    def visit(p: pathlib.Path, d: int):
        if p.is_file():
            if is_log_candidate(p):
                found.append(p)
            return
        if not p.is_dir():
            return
        if log_dir_kind(p):
            found.append(p)
            return
        if d > 0:
            for c in sorted(p.iterdir()):
                visit(c, d - 1)

    for raw in paths:
        visit(pathlib.Path(raw), depth)
    return found


@contextlib.contextmanager
def opened(paths: list[str]):
    """Yield local paths, extracting any .zip (e.g. from the History Server /logs endpoint) first."""
    with contextlib.ExitStack() as stack:
        out = []
        for raw in paths:
            p = pathlib.Path(raw)
            if not p.exists():
                raise InputError(f"no such file or folder: {raw}")
            if p.is_file() and zipfile.is_zipfile(p):
                tmp = stack.enter_context(tempfile.TemporaryDirectory(prefix="sparklog-"))
                with zipfile.ZipFile(p) as z:
                    for member in z.namelist():
                        target = (pathlib.Path(tmp) / member).resolve()
                        if not str(target).startswith(str(pathlib.Path(tmp).resolve())):
                            raise InputError(f"unsafe path in zip: {member}")
                    z.extractall(tmp)
                out.append(tmp)
            else:
                out.append(str(p))
        yield out


# -------------------------------------------------------------------------------------- model
def ts_iso(ms) -> str | None:
    if not ms:
        return None
    return dt.datetime.fromtimestamp(ms / 1000, tz=dt.timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def num(v) -> float | None:
    try:
        return float(v)
    except (TypeError, ValueError):
        return None


class Stage:
    __slots__ = ("sid", "attempt", "name", "num_tasks", "submit", "complete", "failure", "parents", "scopes",
                 "rdd_names", "details", "sql_id", "job_ids", "cols", "idx", "exe", "failed", "killed",
                 "failed_dur", "fail_reasons", "fail_samples", "speculative", "localities")

    def __init__(self, sid: int, attempt: int):
        self.sid, self.attempt = sid, attempt
        self.name, self.num_tasks, self.submit, self.complete, self.failure = "", 0, None, None, None
        self.parents, self.scopes, self.rdd_names, self.details = [], [], set(), ""
        self.sql_id, self.job_ids = None, []
        self.cols = {c: array.array("d") for c in TASK_COLS}
        self.idx, self.exe = array.array("l"), array.array("l")
        self.failed = self.killed = self.speculative = 0
        self.failed_dur = 0.0
        self.fail_reasons: dict[str, int] = {}
        self.fail_samples: list[dict] = []
        self.localities: dict[str, int] = {}


class App:
    def __init__(self):
        self.notes: list[str] = []
        self.bad_lines = 0
        self.spark_version = self.app_id = self.name = None
        self.start = self.end = None
        self.last_ts = 0
        self.config: dict[str, str] = {}
        self.master = None
        self.profiles: dict[int, dict] = {}
        self.executors: dict[str, dict] = {}
        self.exe_index: dict[str, int] = {}
        self.jobs: dict[int, dict] = {}
        self.stages: dict[tuple, Stage] = {}
        self.sql: dict[int, dict] = {}
        self.acc: dict[int, float] = {}

    # ---- parsing
    def feed(self, path: pathlib.Path, only: set | None = None):
        for line in iter_lines(path, self.notes):
            m = EVENT_RE.match(line)
            name = m.group(1) if m else None
            short = name.rsplit("SparkListener", 1)[-1] if name and name.startswith("org.apache.spark.sql") else name
            if name is not None:
                if short not in HANDLED or (only is not None and short not in only):
                    continue
            try:
                e = json.loads(line)
            except ValueError:
                if line.strip():
                    self.bad_lines += 1
                continue
            if name is None:
                name = e.get("Event", "")
                short = name.rsplit("SparkListener", 1)[-1] if name.startswith("org.apache.spark.sql") else name
                if short not in HANDLED or (only is not None and short not in only):
                    continue
            getattr(self, "on_" + short)(e)

    def _ts(self, t):
        if t and t > self.last_ts:
            self.last_ts = t
        return t

    def on_SparkListenerLogStart(self, e):
        self.spark_version = e.get("Spark Version")

    def on_SparkListenerApplicationStart(self, e):
        self.app_id, self.name = e.get("App ID"), e.get("App Name")
        self.start = self._ts(e.get("Timestamp"))

    def on_SparkListenerApplicationEnd(self, e):
        self.end = self._ts(e.get("Timestamp"))

    def on_SparkListenerEnvironmentUpdate(self, e):
        props = e.get("Spark Properties") or {}
        if isinstance(props, list):
            props = {kv[0]: kv[1] for kv in props if len(kv) == 2}
        for k in CONFIG_ALLOWLIST:
            if k in props:
                v = str(props[k])
                self.config[k] = v.split("://")[0] + "://…" if k == "spark.master" and "://" in v else v
        self.master = self.config.get("spark.master")

    def on_SparkListenerResourceProfileAdded(self, e):
        req = e.get("Executor Resource Requests") or {}
        task = e.get("Task Resource Requests") or {}
        self.profiles[e.get("Resource Profile Id", 0)] = {
            "cores": (req.get("cores") or {}).get("Amount"),
            "memory_mb": (req.get("memory") or {}).get("Amount"),
            "task_cpus": (task.get("cpus") or {}).get("Amount") or 1}

    def on_SparkListenerExecutorAdded(self, e):
        info = e.get("Executor Info") or {}
        eid = str(e.get("Executor ID"))
        self.executors[eid] = {"added": self._ts(e.get("Timestamp")), "removed": None,
                               "cores": info.get("Total Cores") or 1, "reason": None}

    def on_SparkListenerExecutorRemoved(self, e):
        ex = self.executors.get(str(e.get("Executor ID")))
        if ex:
            ex["removed"] = self._ts(e.get("Timestamp"))
            ex["reason"] = e.get("Removed Reason") or ""

    def on_SparkListenerJobStart(self, e):
        props = e.get("Properties") or {}
        sql_id = props.get("spark.sql.execution.id")
        job = {"id": e.get("Job ID"), "submit": self._ts(e.get("Submission Time")), "complete": None,
               "result": None, "stage_ids": e.get("Stage IDs") or [],
               "sql_id": int(sql_id) if sql_id not in (None, "") else None,
               "description": redact(props.get("spark.job.description") or props.get("callSite.short") or "", 160),
               "group": redact(props.get("spark.jobGroup.id") or "", 80)}
        self.jobs[job["id"]] = job
        for si in e.get("Stage Infos") or []:
            if not job["description"] and si.get("Stage Name"):
                job["callsite"] = redact(si.get("Stage Name"), 120)

    def on_SparkListenerJobEnd(self, e):
        job = self.jobs.get(e.get("Job ID"))
        if job:
            job["complete"] = self._ts(e.get("Completion Time"))
            res = e.get("Job Result") or {}
            job["result"] = res.get("Result")
            if res.get("Result") != "JobSucceeded":
                job["error"] = redact((res.get("Exception") or {}).get("Message", ""), 160)

    def _stage(self, info: dict) -> Stage:
        key = (info.get("Stage ID"), info.get("Stage Attempt ID", 0))
        st = self.stages.get(key)
        if st is None:
            st = self.stages[key] = Stage(*key)
        st.name = info.get("Stage Name") or st.name
        st.num_tasks = info.get("Number of Tasks") or st.num_tasks
        st.parents = info.get("Parent IDs") or st.parents
        if info.get("Details"):
            st.details = info["Details"]
        if not st.scopes:
            for r in info.get("RDD Info") or []:
                st.rdd_names.add(r.get("Name") or "")
                try:
                    scope = json.loads(r.get("Scope") or "{}").get("name")
                except ValueError:
                    scope = None
                if scope and scope not in st.scopes:
                    st.scopes.append(scope)
        return st

    def on_SparkListenerStageSubmitted(self, e):
        st = self._stage(e.get("Stage Info") or {})
        st.submit = self._ts((e.get("Stage Info") or {}).get("Submission Time"))
        sql_id = (e.get("Properties") or {}).get("spark.sql.execution.id")
        if sql_id not in (None, ""):
            st.sql_id = int(sql_id)

    def on_SparkListenerStageCompleted(self, e):
        info = e.get("Stage Info") or {}
        st = self._stage(info)
        st.submit = st.submit or info.get("Submission Time")
        st.complete = self._ts(info.get("Completion Time"))
        if info.get("Failure Reason"):
            st.failure = redact(info["Failure Reason"].splitlines()[0], 200)
        for a in info.get("Accumulables") or []:
            if str(a.get("Name", "")).startswith("internal.metrics."):
                continue
            v = num(a.get("Value"))
            if v is not None and v > self.acc.get(a.get("ID"), float("-inf")):
                self.acc[a.get("ID")] = v

    def on_SparkListenerTaskEnd(self, e):
        key = (e.get("Stage ID"), e.get("Stage Attempt ID", 0))
        st = self.stages.get(key)
        if st is None:
            st = self.stages[key] = Stage(*key)
        ti = e.get("Task Info") or {}
        launch, finish = ti.get("Launch Time") or 0, self._ts(ti.get("Finish Time")) or 0
        dur = max(0, finish - launch)
        reason = e.get("Task End Reason") or {}
        if ti.get("Speculative"):
            st.speculative += 1
        if reason.get("Reason", "Success") != "Success" or ti.get("Failed") or ti.get("Killed"):
            if reason.get("Reason") == "TaskKilled" or ti.get("Killed"):
                st.killed += 1
            else:
                st.failed += 1
            st.failed_dur += dur
            summary = exception_summary(reason)
            st.fail_reasons[reason.get("Reason", "Unknown")] = st.fail_reasons.get(reason.get("Reason", "Unknown"), 0) + 1
            if len(st.fail_samples) < 5:
                st.fail_samples.append({"task_index": ti.get("Index"), "attempt": ti.get("Attempt"),
                                        "after_s": round(dur / 1000, 1), "error": summary})
            return
        m = e.get("Task Metrics") or {}
        sr, sw = m.get("Shuffle Read Metrics") or {}, m.get("Shuffle Write Metrics") or {}
        c = st.cols
        c["dur"].append(dur)
        c["run"].append(m.get("Executor Run Time") or 0)
        c["gc"].append(m.get("JVM GC Time") or 0)
        c["in_b"].append((m.get("Input Metrics") or {}).get("Bytes Read") or 0)
        c["sr_b"].append((sr.get("Remote Bytes Read") or 0) + (sr.get("Local Bytes Read") or 0))
        c["sw_b"].append(sw.get("Shuffle Bytes Written") or 0)
        c["sp_mem"].append(m.get("Memory Bytes Spilled") or 0)
        c["sp_disk"].append(m.get("Disk Bytes Spilled") or 0)
        c["out_b"].append((m.get("Output Metrics") or {}).get("Bytes Written") or 0)
        c["res_b"].append(m.get("Result Size") or 0)
        c["fetch"].append(sr.get("Fetch Wait Time") or 0)
        c["launch"].append(launch)
        st.idx.append(ti.get("Index") or 0)
        eid = str(ti.get("Executor ID"))
        st.exe.append(self.exe_index.setdefault(eid, len(self.exe_index)))
        loc = ti.get("Locality") or "?"
        st.localities[loc] = st.localities.get(loc, 0) + 1

    def on_SQLExecutionStart(self, e):
        self.sql[e.get("executionId")] = {
            "id": e.get("executionId"), "root": e.get("rootExecutionId"), "start": self._ts(e.get("time")),
            "end": None, "description": redact(e.get("description") or "", 160), "plan": e.get("sparkPlanInfo"),
            "error": None,
            "configs": {k: v for k, v in (e.get("modifiedConfigs") or {}).items() if k in CONFIG_ALLOWLIST}}

    def on_SQLAdaptiveExecutionUpdate(self, e):
        s = self.sql.get(e.get("executionId"))
        if s and e.get("sparkPlanInfo"):
            s["plan"] = e["sparkPlanInfo"]

    def on_SQLExecutionEnd(self, e):
        s = self.sql.get(e.get("executionId"))
        if s:
            s["end"] = self._ts(e.get("time"))
            if e.get("errorMessage"):
                s["error"] = redact(str(e["errorMessage"]).splitlines()[0], 160)

    def on_DriverAccumUpdates(self, e):
        for pair in e.get("accumUpdates") or []:
            if len(pair) == 2:
                v = num(pair[1])
                if v is not None and v > self.acc.get(pair[0], float("-inf")):
                    self.acc[pair[0]] = v

    # ---- derived
    def finish(self):
        by_sid: dict[int, list[Stage]] = {}
        for (sid, _a), st in self.stages.items():
            by_sid.setdefault(sid, []).append(st)
        for job in self.jobs.values():
            for sid in job["stage_ids"]:
                for st in by_sid.get(sid, []):
                    if job["id"] not in st.job_ids:
                        st.job_ids.append(job["id"])
                    if st.sql_id is None:
                        st.sql_id = job["sql_id"]
        self.by_sql: dict = {}
        for st in self.stages.values():
            self.by_sql.setdefault(st.sql_id, []).append(st)
        self._max_cores = None
        if not self.end:
            self.notes.append("No application-end event: the app was still running, crashed, or the log is "
                              "incomplete. Times run to the last event in the log.")
        if self.bad_lines:
            self.notes.append(f"{self.bad_lines} lines could not be parsed and were skipped")
        if not self.executors:
            self.notes.append("No executor events: executor time and utilization are unknown")
        if (self.master or "").startswith("local"):
            self.notes.append("Local mode: the driver is the only executor")
        return self

    @property
    def t0(self):
        return self.start or min([j["submit"] for j in self.jobs.values() if j["submit"]] or [self.last_ts])

    @property
    def t1(self):
        return self.end or self.last_ts

    def at(self, t):
        return None if not t else round((t - self.t0) / 1000, 1)

    def cores_at(self, t) -> int:
        if not t:
            return self.max_cores()
        return sum(x["cores"] for x in self.executors.values()
                   if (x["added"] or 0) <= t and (x["removed"] is None or x["removed"] > t)) or self.max_cores()

    def max_cores(self) -> int:
        if getattr(self, "_max_cores", None):
            return self._max_cores
        events = []
        for x in self.executors.values():
            events.append((x["added"] or self.t0, x["cores"]))
            events.append((x["removed"] or self.t1, -x["cores"]))
        best = cur = 0
        for _, d in sorted(events, key=lambda p: (p[0], p[1])):
            cur += d
            best = max(best, cur)
        self._max_cores = best or 1
        return self._max_cores

    def task_cpus(self) -> float:
        v = num(self.config.get("spark.task.cpus"))
        return v or (self.profiles.get(0) or {}).get("task_cpus") or 1


# ------------------------------------------------------------------------------------ helpers
def load(log_arg: str, app_id: str | None = None, only: set | None = None) -> App:
    with opened([log_arg]) as paths:
        logs = discover(paths) if pathlib.Path(paths[0]).is_dir() and not _is_single_log_dir(pathlib.Path(paths[0])) \
            else [pathlib.Path(paths[0])]
        if len(logs) > 1:
            if not app_id:
                raise InputError(f"{log_arg} holds {len(logs)} event logs; run `apps` on it and pass --app ID")
            logs = [p for p in logs if app_id in p.name] or logs
            if len(logs) > 1:
                matches, unreadable = [], []
                for p in logs:
                    a = App()
                    try:
                        for f in log_files(p):
                            a.feed(f, {"SparkListenerApplicationStart"})
                    except InputError as e:
                        unreadable.append(str(e))
                        continue
                    if a.app_id == app_id:
                        matches.append(p)
                if not matches and unreadable:
                    raise InputError(f"no readable event log for app {app_id}; skipped: {unreadable[0]}")
                logs = matches
            if not logs:
                raise InputError(f"no event log for app {app_id} in {log_arg}")
        if not logs:
            raise InputError(f"no event log found in {log_arg}")
        app = App()
        for f in log_files(logs[0]):
            app.feed(f, only)
        return app.finish()


def _is_single_log_dir(p: pathlib.Path) -> bool:
    return log_dir_kind(p) is not None


def quantiles(values, qs=(0.0, 0.25, 0.5, 0.75, 0.95, 1.0)) -> list:
    if not values:
        return [None] * len(qs)
    s = sorted(values)
    n = len(s)
    return [s[min(n - 1, max(0, int(round(q * (n - 1)))))] for q in qs]


def s1(ms) -> float | None:
    """Milliseconds to seconds: 1 decimal from 10 s, 2 from 1 s, 3 below."""
    if ms is None:
        return None
    x = ms / 1000
    return round(x, 1 if abs(x) >= 10 else 2 if abs(x) >= 1 else 3)


def sig(x: float, digits: int = 3) -> float:
    """Round to significant digits, so 0.00218 GB stays readable next to 1,234 GB."""
    if not x:
        return 0.0
    return round(x, max(0, digits - 1 - int(math.floor(math.log10(abs(x))))))


def mb(b) -> float | None:
    return None if b is None else sig(b / 1e6)


def gb(b) -> float | None:
    return None if b is None else sig(b / 1e9)


def union_ms(intervals) -> float:
    total, cur_s, cur_e = 0, None, None
    for s, e in sorted((s, e) for s, e in intervals if s is not None and e is not None and e >= s):
        if cur_e is None or s > cur_e:
            if cur_e is not None:
                total += cur_e - cur_s
            cur_s, cur_e = s, e
        else:
            cur_e = max(cur_e, e)
    if cur_e is not None:
        total += cur_e - cur_s
    return total


def user_frames(details: str, n: int = 3) -> list[str]:
    out = []
    for line in (details or "").splitlines():
        line = line.strip()
        if line and not USER_FRAME_SKIP.match(line) and not line.startswith("<"):
            out.append(redact(line, 160))
        if len(out) >= n:
            break
    return out


# ---------------------------------------------------------------------------- stage records
def stage_row(app: App, st: Stage) -> dict:
    c = st.cols
    n = len(c["dur"])
    task_ms = sum(c["dur"])
    q = quantiles(c["dur"])
    wall = (st.complete - st.submit) if st.complete and st.submit else None
    cores = app.cores_at(st.submit)
    run = sum(c["run"])
    rec = {
        "stage": st.sid if st.attempt == 0 else f"{st.sid}.{st.attempt}",
        "name": redact(st.name, 120), "jobs": st.job_ids[:5], "sql": st.sql_id,
        "at_s": app.at(st.submit), "wall_s": s1(wall), "tasks": st.num_tasks or n, "tasks_ok": n,
        "failed": st.failed, "killed": st.killed,
        "task_time_s": s1(task_ms), "cores": cores,
        "task_s": {"p50": s1(q[2]), "p95": s1(q[4]), "max": s1(q[5])},
        "skew": round(q[5] / max(q[2], 100), 1) if n >= 4 and q[5] else None,
        "input_gb": gb(sum(c["in_b"])), "shuffle_read_gb": gb(sum(c["sr_b"])),
        "shuffle_write_gb": gb(sum(c["sw_b"])), "output_gb": gb(sum(c["out_b"])),
        "spill_disk_gb": gb(sum(c["sp_disk"])), "spill_mem_gb": gb(sum(c["sp_mem"])),
        "gc_share": round(sum(c["gc"]) / run, 2) if run else None,
        "operators": [redact(s, 60) for s in st.scopes[:8]],
    }
    if st.failure:
        rec["failure"] = st.failure
    if "PythonRDD" in st.rdd_names:
        rec["python_rdd"] = True
    return rec


def stage_detail(app: App, st: Stage) -> dict:
    rec = stage_row(app, st)
    c = st.cols
    labels = ["min", "p25", "p50", "p75", "p95", "max"]
    dist = {}
    for col, key, conv in (("dur", "duration_s", s1), ("run", "run_s", s1), ("gc", "gc_s", s1),
                           ("in_b", "input_mb", mb), ("sr_b", "shuffle_read_mb", mb), ("sw_b", "shuffle_write_mb", mb),
                           ("sp_disk", "spill_disk_mb", mb), ("res_b", "result_mb", mb), ("fetch", "fetch_wait_s", s1)):
        if any(c[col]):
            dist[key] = dict(zip(labels, [conv(v) for v in quantiles(c[col])]))
    rec["distribution"] = dist
    order = sorted(range(len(c["dur"])), key=lambda i: -c["dur"][i])[:5]
    exe_names = {v: k for k, v in app.exe_index.items()}
    rec["slowest_tasks"] = [{"index": st.idx[i], "executor": exe_names.get(st.exe[i]),
                             "at_s": app.at(c["launch"][i]), "duration_s": s1(c["dur"][i]),
                             "input_mb": mb(c["in_b"][i]), "shuffle_read_mb": mb(c["sr_b"][i]),
                             "spill_disk_mb": mb(c["sp_disk"][i]), "gc_s": s1(c["gc"][i])} for i in order]
    rec["tasks_spilling"] = sum(1 for v in c["sp_disk"] if v > 0)
    rec["locality"] = st.localities
    if st.speculative:
        rec["speculative_tasks"] = st.speculative
    if st.failed or st.killed:
        rec["failures"] = {"by_reason": st.fail_reasons, "wasted_s": s1(st.failed_dur), "samples": st.fail_samples}
    rec["code"] = user_frames(st.details)
    rec["parents"] = st.parents
    return rec


# ------------------------------------------------------------------------------- sql records
def plan_nodes(node: dict, depth: int = 0, out: list | None = None) -> list:
    out = [] if out is None else out
    if not node:
        return out
    out.append((depth, node))
    for ch in node.get("children") or []:
        plan_nodes(ch, depth + 1, out)
    return out


def node_metrics(app: App, node: dict) -> dict:
    vals = {}
    for m in node.get("metrics") or []:
        v = app.acc.get(m.get("accumulatorId"))
        if v is None or m.get("metricType") == "average":
            continue
        vals[(m.get("name"), m.get("metricType"))] = v
    return vals


def metric(vals: dict, name: str):
    for (n, _t), v in vals.items():
        if n == name:
            return v
    return None


def is_scan(name: str) -> bool:
    return name.startswith(("Scan ", "FileScan", "BatchScan", "PhotonScan")) or name == "Scan"


def scan_name(name: str) -> str:
    return redact(re.sub(r"\s+", " ", name).strip(), 120)


def first_exchange_size(app: App, node: dict):
    """Data size of the first shuffle exchange below a join input."""
    stack = [node]
    while stack:
        n = stack.pop(0)
        nm = n.get("nodeName", "")
        if "Exchange" in nm and "Broadcast" not in nm:
            return metric(node_metrics(app, n), "data size")
        if "Join" in nm:
            return None
        stack.extend(n.get("children") or [])
    return None


def sql_operators(app: App, s: dict) -> list[dict]:
    ops = []
    for depth, n in plan_nodes(s.get("plan") or {}):
        name = n.get("nodeName", "")
        if name in PASS_THROUGH or name.startswith("WholeStageCodegen"):
            continue
        vals = node_metrics(app, n)
        rec = {"depth": depth, "op": scan_name(name) if is_scan(name) else redact(name, 80)}
        for label, mname, conv in (("rows", "number of output rows", int), ("files", "number of files read", int),
                                   ("partitions_read", "number of partitions read", int),
                                   ("read_mb", "size of files read", mb), ("data_mb", "data size", mb),
                                   ("spill_mb", "spill size", mb), ("written_files", "number of written files", int),
                                   ("written_mb", "written output", mb), ("dynamic_parts", "number of dynamic part", int),
                                   ("partitions", "number of partitions", int),
                                   ("coalesced", "number of coalesced partitions", int),
                                   ("skewed_splits", "number of skewed splits", int)):
            v = metric(vals, mname)
            if v is not None:
                rec[label] = conv(v)
        if is_scan(name):
            md = n.get("metadata") or {}
            rec["format"] = md.get("Format")
            loc = md.get("Location") or ""
            mloc = re.search(r"\[(.*)\]\s*$", loc)
            rec["location"] = redact((mloc.group(1) if mloc else loc).split(",")[0], 120) or None
            rec["partition_filter_columns"] = filter_columns(md.get("PartitionFilters", ""))
            rec["pushed_filters"] = pushed_kinds(md.get("PushedFilters", ""))
            rec["data_filter_columns"] = filter_columns(md.get("DataFilters", ""))
            rec["columns_read"] = len(re.findall(r"[A-Za-z_][A-Za-z0-9_]*:", md.get("ReadSchema", "")))
        ops.append({k: v for k, v in rec.items() if v not in (None, [], "")})
    return ops


def sql_flags(app: App, s: dict) -> list[str]:
    flags, counts = [], {}
    for _d, n in plan_nodes(s.get("plan") or {}):
        nm = n.get("nodeName", "")
        key = ("Python: " + nm) if PYTHON_OPS.search(nm) else nm
        if any(k in nm for k in ("Join", "CartesianProduct")) or PYTHON_OPS.search(nm) or nm in ("Window", "Generate"):
            counts[key] = counts.get(key, 0) + 1
    flags += [k if v == 1 else f"{k} ×{v}" for k, v in counts.items()]
    files = size = written = wsize = 0
    for _d, n in plan_nodes(s.get("plan") or {}):
        vals = node_metrics(app, n)
        files += metric(vals, "number of files read") or 0
        size += metric(vals, "size of files read") or 0
        written += metric(vals, "number of written files") or 0
        wsize += metric(vals, "written output") or 0
    if files:
        flags.append(f"read {int(files)} files, {gb(size)} GB")
    if written:
        flags.append(f"wrote {int(written)} files, {gb(wsize)} GB")
    return flags


def sql_stages(app: App, sql_id) -> list[Stage]:
    return getattr(app, "by_sql", {}).get(sql_id, [])


def sql_row(app: App, s: dict) -> dict:
    sts = sql_stages(app, s["id"])
    rec = {"sql": s["id"], "description": s["description"], "at_s": app.at(s["start"]),
           "wall_s": s1(s["end"] - s["start"]) if s["end"] and s["start"] else None,
           "jobs": sorted({j for st in sts for j in st.job_ids}), "stages": sorted({st.sid for st in sts}),
           "task_time_s": s1(sum(sum(st.cols["dur"]) for st in sts)), "flags": sql_flags(app, s)}
    if s.get("root") not in (None, s["id"]):
        rec["root"] = s["root"]
    if s.get("error"):
        rec["error"] = s["error"]
    if s.get("configs"):
        rec["configs"] = s["configs"]
    return rec


# ------------------------------------------------------------------------------------ checks
def run_checks(app: App, th: dict) -> list[dict]:
    out = []
    min_ms = th["min_seconds"] * 1000
    for st in app.stages.values():
        c = st.cols
        n = len(c["dur"])
        if not n or not st.submit or not st.complete:
            continue
        wall = st.complete - st.submit
        cores = app.cores_at(st.submit)
        task_ms = sum(c["dur"])
        q = quantiles(c["dur"])
        label = st.sid if st.attempt == 0 else f"{st.sid}.{st.attempt}"
        base = {"stage": label, "sql": st.sql_id, "wall_s": s1(wall)}
        # SP1 skew / stragglers
        if n >= 4 and q[5] >= th["skew_ratio"] * max(q[2], 100):
            balanced = max(task_ms / min(n, cores), q[2])
            at_stake = max(0, wall - balanced)
            if at_stake >= min_ms:
                i = max(range(n), key=lambda k: c["dur"][k])
                data = c["in_b"][i] + c["sr_b"][i]
                med = quantiles([a + b for a, b in zip(c["in_b"], c["sr_b"])])[2] or 0
                kind = "data skew" if data >= 3 * max(med, 1) and data > 0 else "straggler (no more data than the others)"
                out.append({**base, "pattern": "SP1", "check": f"Skewed stage: {kind}",
                            "evidence": {"slowest_task_s": s1(q[5]), "median_task_s": s1(q[2]), "tasks": n,
                                         "slowest_task_data_mb": mb(data), "median_task_data_mb": mb(med)},
                            "time_at_stake_s": s1(at_stake)})
        # SP2 memory pressure: spill and GC
        spill = sum(c["sp_disk"])
        run = sum(c["run"]) or 1
        gc = sum(c["gc"]) / run
        if (spill >= th["min_spill_gb"] * 1e9 and spill > 0) or (gc >= th["gc_share"] and wall >= min_ms):
            if wall >= min_ms or spill >= max(th["min_spill_gb"], 0.001) * 1e9:
                out.append({**base, "pattern": "SP2", "check": "Memory pressure: spill to disk" if spill else "Memory pressure: GC",
                            "evidence": {"spill_disk_gb": gb(spill), "spill_mem_gb": gb(sum(c["sp_mem"])),
                                         "tasks_spilling": sum(1 for v in c["sp_disk"] if v > 0), "tasks": n,
                                         "gc_share": round(gc, 2), "shuffle_read_gb": gb(sum(c["sr_b"]))}})
        # SP3 task count
        ideal = task_ms / max(1, min(n, cores))
        if n >= 4 * cores and q[2] < th["tiny_task_ms"] and wall >= min_ms:
            out.append({**base, "pattern": "SP3", "check": "Too many tiny tasks",
                        "evidence": {"tasks": n, "median_task_ms": q[2], "cores": cores,
                                     "shuffle_read_mb_per_task_p50": mb(quantiles(c["sr_b"])[2]),
                                     "time_not_running_share": round(1 - sum(c["run"]) / task_ms, 2) if task_ms else None},
                        "time_at_stake_s": s1(max(0, wall - task_ms / cores))})
        elif n < cores / 2 and wall >= min_ms and q[5] >= min_ms / 2:
            out.append({**base, "pattern": "SP3", "check": "Too few tasks for the cores available",
                        "evidence": {"tasks": n, "cores": cores, "median_task_s": s1(q[2]),
                                     "input_gb": gb(sum(c["in_b"])), "shuffle_read_gb": gb(sum(c["sr_b"]))},
                        "time_at_stake_s": s1(max(0, wall - ideal * n / cores))})
        # SP10 failures and retries (per stage)
        if st.failed or st.attempt > 0 or st.failure:
            out.append({**base, "pattern": "SP10", "check": "Failed tasks or stage retries",
                        "evidence": {"failed_tasks": st.failed, "attempt": st.attempt,
                                     "by_reason": st.fail_reasons, "wasted_task_s": s1(st.failed_dur),
                                     "stage_failure": st.failure,
                                     "sample_error": st.fail_samples[0]["error"] if st.fail_samples else None}})

    for s in app.sql.values():
        nodes = plan_nodes(s.get("plan") or {})
        base = {"sql": s["id"], "description": s["description"],
                "wall_s": s1(s["end"] - s["start"]) if s["end"] and s["start"] else None}
        for idx, (_d, n) in enumerate(nodes):
            nm = n.get("nodeName", "")
            vals = node_metrics(app, n)
            if is_scan(nm):
                md = n.get("metadata") or {}
                files, size = metric(vals, "number of files read"), metric(vals, "size of files read")
                parts = metric(vals, "number of partitions read")
                if files and files >= th["min_files"] and size is not None and size / files < th["small_file_mb"] * 1e6:
                    out.append({**base, "pattern": "SP4", "check": "Small files read",
                                "evidence": {"scan": scan_name(nm), "files": int(files), "avg_file_mb": mb(size / files),
                                             "read_gb": gb(size)}})
                pf = md.get("PartitionFilters")
                if parts and parts > 1 and pf is not None and not filter_columns(pf) and (size or 0) >= th["min_scan_gb"] * 1e9:
                    out.append({**base, "pattern": "SP5", "check": "Partitioned table read without a partition filter",
                                "evidence": {"scan": scan_name(nm), "partitions_read": int(parts), "read_gb": gb(size),
                                             "files": int(files or 0),
                                             "filter_columns": filter_columns(md.get("DataFilters", ""))}})
            written, wsize = metric(vals, "number of written files"), metric(vals, "written output")
            if written and written >= th["min_files"] and wsize is not None and wsize / written < th["small_file_mb"] * 1e6:
                out.append({**base, "pattern": "SP4", "check": "Small files written",
                            "evidence": {"files": int(written), "avg_file_mb": mb(wsize / written), "written_gb": gb(wsize),
                                         "dynamic_partitions": int(metric(vals, "number of dynamic part") or 0)}})
            if "NestedLoopJoin" in nm or "CartesianProduct" in nm:
                out.append({**base, "pattern": "SP6", "check": f"{nm}: every row compared with every row",
                            "evidence": {"operator": nm, "output_rows": int(metric(vals, "number of output rows") or 0)}})
            elif "SortMergeJoin" in nm:
                sizes = [first_exchange_size(app, ch) for ch in n.get("children") or []]
                known = [x for x in sizes if x is not None]
                if len(known) == 2 and min(known) <= th["broadcast_mb"] * 1e6:
                    out.append({**base, "pattern": "SP6", "check": "Sort-merge join with a side small enough to broadcast",
                                "evidence": {"small_side_mb": mb(min(known)), "large_side_mb": mb(max(known)),
                                             "output_rows": int(metric(vals, "number of output rows") or 0),
                                             "autoBroadcastJoinThreshold": app.config.get("spark.sql.autoBroadcastJoinThreshold")
                                             or s.get("configs", {}).get("spark.sql.autoBroadcastJoinThreshold")}})
            if PYTHON_OPS.search(nm):
                sts = sql_stages(app, s["id"])
                out.append({**base, "pattern": "SP7", "check": f"Python UDF ({nm})",
                            "evidence": {"operator": nm, "rows": int(metric(vals, "number of output rows") or 0),
                                         "task_time_s": s1(sum(sum(st.cols["dur"]) for st in sts))}})
    # Python RDD API stages (rdd.map(lambda ...) in PySpark)
    py_rdd = [st for st in app.stages.values() if "PythonRDD" in st.rdd_names and len(st.cols["dur"])]
    if py_rdd:
        out.append({"pattern": "SP7", "check": "PySpark RDD API (rows pass through Python)",
                    "evidence": {"stages": sorted({st.sid for st in py_rdd})[:10],
                                 "task_time_s": s1(sum(sum(st.cols["dur"]) for st in py_rdd))}})

    # App-level checks
    t = app_times(app)
    if t["driver_only_s"] is not None and t["driver_only_s"] * 1000 >= max(min_ms, 0.2 * t["duration_s"] * 1000):
        jobs = [j for j in app.jobs.values() if j["submit"] and j["complete"]]
        short = sum(1 for j in jobs if j["complete"] - j["submit"] < 1000)
        out.append({"pattern": "SP8", "check": "Time with no Spark job running (driver-side work or waiting)",
                    "evidence": {"driver_only_s": t["driver_only_s"], "duration_s": t["duration_s"],
                                 "share": round(t["driver_only_s"] / t["duration_s"], 2) if t["duration_s"] else None,
                                 "jobs": len(jobs), "jobs_under_1s": short,
                                 "largest_gaps": largest_gaps(app, 3),
                                 "result_to_driver_mb": mb(sum(sum(st.cols["res_b"]) for st in app.stages.values()))},
                    "time_at_stake_s": t["driver_only_s"]})
    u = utilization(app)
    if u["allocated_core_h"] and u["utilization"] is not None and u["utilization"] < th["utilization"] \
            and u["idle_core_h"] >= th["min_idle_core_h"]:
        out.append({"pattern": "SP9", "check": "Executors allocated but idle",
                    "evidence": {**u, "dynamic_allocation": app.config.get("spark.dynamicAllocation.enabled", "not set"),
                                 "executors": len(app.executors), "max_cores": app.max_cores()}})
    lost = [x for x in app.executors.values() if x["reason"] and classify_removal(x["reason"]) in
            ("memory", "decommissioned/preempted", "heartbeat timeout")]
    if lost:
        kinds = {}
        for x in lost:
            kinds[classify_removal(x["reason"])] = kinds.get(classify_removal(x["reason"]), 0) + 1
        out.append({"pattern": "SP10", "check": "Executors lost",
                    "evidence": {"by_kind": kinds, "sample_reason": redact(lost[0]["reason"], 160)}})
    order = {"SP%d" % i: i for i in range(1, 11)}
    return sorted(out, key=lambda r: (order.get(r["pattern"], 99), -(r.get("time_at_stake_s") or 0)))


def largest_gaps(app: App, n: int) -> list[dict]:
    """The longest stretches with no job running: where the driver was busy (or waiting)."""
    spans = sorted((j["submit"], j["complete"]) for j in app.jobs.values() if j["submit"] and j["complete"])
    gaps, cur = [], app.t0
    for s, e in spans:
        if s > cur:
            gaps.append((s - cur, cur, s))
        cur = max(cur, e)
    if app.t1 > cur:
        gaps.append((app.t1 - cur, cur, app.t1))
    out = []
    for length, a, b in sorted(gaps, reverse=True)[:n]:
        before = max((j for j in app.jobs.values() if j["complete"] and j["complete"] <= a),
                     key=lambda j: j["complete"], default=None)
        after = min((j for j in app.jobs.values() if j["submit"] and j["submit"] >= b),
                    key=lambda j: j["submit"], default=None)
        out.append({"at_s": app.at(a), "gap_s": s1(length),
                    "after_job": (before or {}).get("description") or (before or {}).get("callsite"),
                    "before_job": (after or {}).get("description") or (after or {}).get("callsite")})
    return out


def app_times(app: App) -> dict:
    duration = app.t1 - app.t0 if app.t1 and app.t0 else None
    jobs_ms = union_ms((j["submit"], j["complete"] or app.t1) for j in app.jobs.values())
    return {"duration_s": s1(duration), "jobs_running_s": s1(jobs_ms),
            "driver_only_s": s1(max(0, duration - jobs_ms)) if duration is not None else None}


def utilization(app: App) -> dict:
    alloc_ms = sum(x["cores"] * max(0, (x["removed"] or app.t1) - (x["added"] or app.t0)) for x in app.executors.values())
    busy_ms = sum(sum(st.cols["dur"]) + st.failed_dur for st in app.stages.values()) * app.task_cpus()
    return {"allocated_core_h": round(alloc_ms / 3.6e6, 3), "busy_core_h": round(busy_ms / 3.6e6, 3),
            "idle_core_h": round(max(0, alloc_ms - busy_ms) / 3.6e6, 3),
            "utilization": round(busy_ms / alloc_ms, 2) if alloc_ms else None}


# --------------------------------------------------------------------------------- commands
def cmd_apps(args) -> dict:
    rows = []
    with opened(args.paths) as paths:
        for log in discover(paths):
            app = App()
            try:
                for f in log_files(log):
                    app.feed(f, APP_ONLY)
            except InputError as e:
                rows.append({"log": log.name, "error": str(e)})
                continue
            app.finish()
            t, u = app_times(app), utilization(app)
            rows.append({"app_id": app.app_id, "name": redact(app.name or "", 80), "spark": app.spark_version,
                         "start": ts_iso(app.t0), "duration_s": t["duration_s"], "finished": bool(app.end),
                         "jobs": len(app.jobs), "failed_jobs": sum(1 for j in app.jobs.values()
                                                                   if j["result"] not in (None, "JobSucceeded")),
                         "executors": len(app.executors), "max_cores": app.max_cores(),
                         "allocated_core_h": u["allocated_core_h"], "log": log.name})
    rows.sort(key=lambda r: -(r.get("allocated_core_h") or 0))
    return {"apps": rows, "count": len(rows),
            "note": "sorted by allocated executor core-hours; open one with `summary <log> --app <app_id>`"}


def summary(app: App, th: dict, price: float | None, top: int) -> dict:
    t, u = app_times(app), utilization(app)
    stages = [st for st in app.stages.values() if st.submit]
    all_c = lambda col: sum(sum(st.cols[col]) for st in app.stages.values())  # noqa: E731
    run = all_c("run")
    rec = {
        "app": {"id": app.app_id, "name": redact(app.name or "", 80), "spark": app.spark_version,
                "master": app.master, "start": ts_iso(app.t0), "end": ts_iso(app.t1), "finished": bool(app.end)},
        "time": {**t, "driver_only_share": round(t["driver_only_s"] / t["duration_s"], 2)
                 if t["duration_s"] else None},
        "executors": {"count": len(app.executors), "max_cores": app.max_cores(),
                      "cores_each": sorted({x["cores"] for x in app.executors.values()}),
                      "removed": _removals(app)},
        "work": {"jobs": len(app.jobs), "failed_jobs": sum(1 for j in app.jobs.values()
                                                           if j["result"] not in (None, "JobSucceeded")),
                 "stages": len(stages), "stage_retries": sum(1 for st in stages if st.attempt > 0),
                 "tasks": sum(len(st.cols["dur"]) for st in stages),
                 "failed_tasks": sum(st.failed for st in stages), "killed_tasks": sum(st.killed for st in stages),
                 "sql_executions": len(app.sql),
                 "input_gb": gb(all_c("in_b")), "output_gb": gb(all_c("out_b")),
                 "shuffle_read_gb": gb(all_c("sr_b")), "shuffle_write_gb": gb(all_c("sw_b")),
                 "spill_disk_gb": gb(all_c("sp_disk")), "gc_share": round(all_c("gc") / run, 2) if run else None},
        "utilization": u,
        "config": app.config,
        "top_stages": [stage_row(app, st) for st in sorted(stages, key=lambda x: -((x.complete or app.t1) - x.submit))[:top]],
        "top_sql": [sql_row(app, s) for s in sorted(app.sql.values(),
                                                    key=lambda x: -((x["end"] or app.t1) - (x["start"] or app.t1)))[:top]],
        "top_jobs": [_job_row(app, j) for j in sorted(app.jobs.values(),
                                                      key=lambda j: -((j["complete"] or app.t1) - (j["submit"] or app.t1)))[:top]],
        "checks": run_checks(app, th),
        "notes": app.notes,
    }
    if price:
        rec["cost"] = {"price_per_core_h": price, "allocated": round(u["allocated_core_h"] * price, 2),
                       "busy": round(u["busy_core_h"] * price, 2), "idle": round(u["idle_core_h"] * price, 2),
                       "note": "executors only; add the driver and any platform fee (e.g. DBUs) separately"}
    return rec


def _removals(app: App) -> dict:
    out = {}
    for x in app.executors.values():
        if x["removed"]:
            k = classify_removal(x["reason"])
            out[k] = out.get(k, 0) + 1
    return out


def _job_row(app: App, j: dict) -> dict:
    rec = {"job": j["id"], "description": j["description"] or j.get("callsite"), "sql": j["sql_id"],
           "at_s": app.at(j["submit"]), "wall_s": s1((j["complete"] or app.t1) - j["submit"]) if j["submit"] else None,
           "stages": j["stage_ids"][:10], "result": j["result"]}
    if j.get("error"):
        rec["error"] = j["error"]
    return rec


def find_stage(app: App, spec: str) -> Stage:
    sid, _, att = spec.partition(".")
    try:
        key = (int(sid), int(att) if att else None)
    except ValueError:
        raise InputError(f"stage id must look like 12 or 12.1, got {spec!r}")
    cands = [st for (s, a), st in app.stages.items() if s == key[0] and (key[1] is None or a == key[1])]
    if not cands:
        raise InputError(f"no stage {spec} in this log")
    return max(cands, key=lambda st: st.attempt) if key[1] is None else cands[0]


# -------------------------------------------------------------------------------- output
def print_table(obj, out=None, indent=""):
    """A readable rendering for humans; the agent should use the default JSON."""
    out = out or sys.stdout
    if isinstance(obj, dict):
        for k, v in obj.items():
            if isinstance(v, list) and v and all(isinstance(r, dict) for r in v):
                print(f"{indent}{k}:", file=out)
                _rows(v, out, indent + "  ")
            elif isinstance(v, dict):
                print(f"{indent}{k}:", file=out)
                print_table(v, out, indent + "  ")
            else:
                print(f"{indent}{k}: {v}", file=out)
    elif isinstance(obj, list):
        _rows(obj, out, indent)


def _rows(rows: list, out, indent: str):
    cols = []
    for r in rows:
        for k in r:
            if k not in cols:
                cols.append(k)
    cells = [[_cell(r.get(c)) for c in cols] for r in rows]
    widths = [min(48, max(len(c), *(len(x[i]) for x in cells))) for i, c in enumerate(cols)]
    print(indent + "  ".join(c.ljust(w)[:w] for c, w in zip(cols, widths)), file=out)
    for row in cells:
        print(indent + "  ".join(x.ljust(w)[:w] for x, w in zip(row, widths)), file=out)


def _cell(v) -> str:
    if v is None:
        return ""
    if isinstance(v, (dict, list)):
        return json.dumps(v, ensure_ascii=False)
    return str(v)


def thresholds(args) -> dict:
    th = dict(DEFAULT_THRESHOLDS)
    for k in th:
        v = getattr(args, k, None)
        if v is not None:
            th[k] = v
    return th


def main(argv=None) -> int:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("command", choices=["apps", "summary", "stages", "stage", "sql", "checks"])
    ap.add_argument("paths", nargs="+", help="event log (or, for apps, files/folders); then a stage or SQL id")
    ap.add_argument("--app", help="application id, when a folder or .zip holds several logs")
    ap.add_argument("--top", type=int, default=10, help="rows in ranked lists (default 10)")
    ap.add_argument("--sort", choices=["wall", "task_time", "spill", "skew"], default="wall", help="for `stages`")
    ap.add_argument("--price-per-core-hour", type=float, help="adds executor cost to `summary`")
    ap.add_argument("--format", choices=["json", "table"], default="json")
    g = ap.add_argument_group("check thresholds (defaults suit production jobs; lower them for small tests)")
    for k, v in DEFAULT_THRESHOLDS.items():
        g.add_argument("--" + k.replace("_", "-"), dest=k, type=type(v), default=None, help=f"default {v}")
    args = ap.parse_args(argv)

    try:
        if args.command == "apps":
            result = cmd_apps(args)
        else:
            log, extra = args.paths[0], args.paths[1:]
            if args.command == "stage" and len(extra) != 1:
                raise InputError("usage: stage LOG STAGE_ID[.ATTEMPT]")
            if args.command in ("summary", "stages", "checks") and extra:
                raise InputError(f"`{args.command}` takes one log; got extra arguments {extra}")
            app = load(log, args.app)
            th = thresholds(args)
            if args.command == "summary":
                result = summary(app, th, args.price_per_core_hour, min(args.top, 5))
            elif args.command == "stages":
                key = {"wall": lambda st: -((st.complete or app.t1) - (st.submit or app.t1)),
                       "task_time": lambda st: -sum(st.cols["dur"]),
                       "spill": lambda st: -sum(st.cols["sp_disk"]),
                       "skew": lambda st: -(stage_row(app, st)["skew"] or 0)}[args.sort]
                sts = sorted((st for st in app.stages.values() if st.submit), key=key)
                result = {"app": app.app_id, "sort": args.sort, "total": len(sts),
                          "stages": [stage_row(app, st) for st in sts[:args.top]]}
            elif args.command == "stage":
                result = stage_detail(app, find_stage(app, extra[0]))
            elif args.command == "checks":
                result = {"app": app.app_id, "thresholds": th, "checks": run_checks(app, th), "notes": app.notes}
            else:  # sql
                if extra:
                    try:
                        s = app.sql[int(extra[0])]
                    except (ValueError, KeyError):
                        raise InputError(f"no SQL execution {extra[0]} in this log")
                    result = {**sql_row(app, s), "operators": sql_operators(app, s),
                              "note": "operator names and metrics only; plan text and literal values are never shown"}
                else:
                    rows = sorted(app.sql.values(), key=lambda x: -((x["end"] or app.t1) - (x["start"] or app.t1)))
                    result = {"app": app.app_id, "total": len(rows), "sql": [sql_row(app, s) for s in rows[:args.top]]}
    except InputError as e:
        print(json.dumps({"ok": False, "error": str(e)}), file=sys.stderr)
        return 2
    if args.format == "table":
        print_table(result)
    else:
        print(json.dumps(result, ensure_ascii=False, separators=(",", ":"), default=str))
    return 0


if __name__ == "__main__":
    sys.exit(main())
