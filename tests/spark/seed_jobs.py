#!/usr/bin/env python3
"""Run deliberately inefficient Spark jobs locally and keep their event logs.

The logs are the test fixtures for sparklog.py: real Spark output, with known problems in known
places. Each step sets a job description so the problems are easy to find again.

    pip install pyspark            # plus Java 17+ (Spark 3.5 needs Java 8/11/17)
    python3 seed_jobs.py --out /tmp/spark-events            # the inefficient app
    python3 seed_jobs.py --out /tmp/spark-events --clean    # a small, well-behaved app

Steps in the inefficient app, and what sparklog.py should report:

  skewed window        80% of rows share one key; one task does most of the work and spills   SP1, SP2
  tiny tasks           AQE off, 600 shuffle partitions for 100k rows                           SP3
  small files          300 tiny Parquet files written, then read back                          SP4
  full scan            partitioned table read with no filter on the partition column           SP5
  pruned scan          the same table with a partition filter (should NOT be flagged)
  sort-merge join      broadcast disabled; a 100-row table joined by shuffling 2M rows         SP6
  range join           non-equi join -> BroadcastNestedLoopJoin                                SP6
  python udf           row-at-a-time Python UDF over 300k rows                                 SP7
  driver work          collect() + Python loop + sleep, then 40 tiny jobs in a loop            SP8, SP9
  flaky task           first attempt of one task fails, the retry succeeds                     SP10

Two literals are planted to test redaction: the e-mail address in "driver work" and the token in
"flaky task". Neither may appear in any sparklog.py output.
"""
from __future__ import annotations

import argparse
import pathlib
import tempfile
import time

PLANTED_EMAIL = "alice.planted@example.com"
PLANTED_TOKEN = "tok-planted-7f3a9"


def session(out: str, name: str, cores: int):
    from pyspark.sql import SparkSession
    return (SparkSession.builder
            .master(f"local[{cores},3]")            # 3 = task attempts allowed in local mode
            .appName(name)
            .config("spark.eventLog.enabled", "true")
            .config("spark.eventLog.dir", pathlib.Path(out).resolve().as_uri())
            .config("spark.ui.enabled", "false")
            .config("spark.ui.showConsoleProgress", "false")
            # Forces spilling in sorts with more than 400k rows per task, so local runs spill.
            .config("spark.shuffle.spill.numElementsForceSpillThreshold", "400000")
            .getOrCreate())


def inefficient(spark, work: pathlib.Path) -> None:
    from pyspark import TaskContext
    from pyspark.sql import Window, functions as F
    sc = spark.sparkContext

    sc.setJobDescription("skewed window")
    # A running total per key: every row of the hot key goes to one task. (A top-N filter such as
    # rn <= 3 would let Spark limit rows before the shuffle, and AQE would merge the partitions, so
    # coalescing is off here to keep the skew visible at this small scale.)
    spark.conf.set("spark.sql.adaptive.coalescePartitions.enabled", "false")
    df = spark.range(0, 3_000_000).select(
        F.when(F.col("id") % 10 < 8, F.lit(0)).otherwise(F.col("id") % 1000).alias("k"), F.col("id").alias("v"))
    w = Window.partitionBy("k").orderBy("v")
    df.withColumn("running", F.sum("v").over(w)).agg(F.max("running")).collect()
    spark.conf.unset("spark.sql.adaptive.coalescePartitions.enabled")

    sc.setJobDescription("tiny tasks")
    spark.conf.set("spark.sql.adaptive.enabled", "false")
    spark.conf.set("spark.sql.shuffle.partitions", "600")
    spark.range(0, 100_000).groupBy((F.col("id") % 50).alias("g")).count().collect()
    spark.conf.unset("spark.sql.adaptive.enabled")
    spark.conf.unset("spark.sql.shuffle.partitions")

    sc.setJobDescription("small files")
    small = str(work / "small_files")
    spark.range(0, 300_000).repartition(300).write.mode("overwrite").parquet(small)
    spark.read.parquet(small).agg(F.sum("id")).collect()

    sc.setJobDescription("full scan")
    events = str(work / "events_by_day")
    (spark.range(0, 600_000)
     .select(F.expr("date_add(DATE'2026-01-01', CAST(id % 60 AS INT))").alias("dt"), F.col("id").alias("v"))
     .write.mode("overwrite").partitionBy("dt").parquet(events))
    spark.read.parquet(events).filter("v % 7 = 0").count()

    sc.setJobDescription("pruned scan")
    spark.read.parquet(events).filter("dt = DATE'2026-01-05'").count()

    sc.setJobDescription("sort-merge join")
    spark.conf.set("spark.sql.autoBroadcastJoinThreshold", "-1")
    big = spark.range(0, 2_000_000).select((F.col("id") % 100).alias("k"), F.col("id").alias("v"))
    dim = spark.range(0, 100).select(F.col("id").alias("k"), (F.col("id") * 3).alias("w"))
    big.join(dim, "k").agg(F.sum("w")).collect()
    spark.conf.unset("spark.sql.autoBroadcastJoinThreshold")

    sc.setJobDescription("range join")
    a = spark.range(0, 6_000).select(F.col("id").alias("x"))
    b = spark.range(0, 600).select((F.col("id") * 10).alias("lo"), (F.col("id") * 10 + 9).alias("hi"))
    a.join(b, (a.x >= b.lo) & (a.x <= b.hi)).count()

    sc.setJobDescription("python udf")
    norm = F.udf(lambda s: s.strip().upper(), "string")
    spark.range(0, 300_000).select(F.concat(F.lit(" name-"), F.col("id").cast("string")).alias("s")) \
        .select(norm("s").alias("n")).agg(F.countDistinct("n")).collect()

    sc.setJobDescription("driver work")
    rows = spark.range(0, 200_000).select(F.col("id"), F.lit(PLANTED_EMAIL).alias("email")) \
        .filter(F.col("email") == PLANTED_EMAIL).collect()
    total = sum(r.id for r in rows)          # work done in Python on the driver
    time.sleep(6)                            # stands in for slow driver-side code
    for i in range(40):                      # a loop of tiny jobs
        spark.range(0, 1_000).filter(F.col("id") == i).count()

    sc.setJobDescription("flaky task")

    def flaky(x):
        ctx = TaskContext.get()
        if ctx.partitionId() == 0 and ctx.attemptNumber() == 0:
            raise RuntimeError(f"simulated failure while reading '{PLANTED_TOKEN}'")
        return x
    spark.range(0, 10_000, numPartitions=4).rdd.map(lambda r: flaky(r.id)).sum()
    print(f"inefficient app done ({total})")


def clean(spark, work: pathlib.Path) -> None:
    from pyspark.sql import functions as F
    spark.sparkContext.setJobDescription("daily rollup")
    df = spark.range(0, 1_000_000).select((F.col("id") % 100).alias("k"), F.col("id").alias("v"))
    df.groupBy("k").agg(F.sum("v")).write.mode("overwrite").parquet(str(work / "rollup"))
    print("clean app done")


def main() -> None:
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--out", required=True, help="event log directory (created if missing)")
    ap.add_argument("--clean", action="store_true", help="run the small, well-behaved app instead")
    ap.add_argument("--cores", type=int, default=4)
    args = ap.parse_args()
    pathlib.Path(args.out).mkdir(parents=True, exist_ok=True)
    name = "costsleuth-seed-clean" if args.clean else "costsleuth-seed-inefficient"
    spark = session(args.out, name, args.cores)
    spark.sparkContext.setLogLevel("ERROR")
    with tempfile.TemporaryDirectory(prefix="costsleuth-seed-") as tmp:
        (clean if args.clean else inefficient)(spark, pathlib.Path(tmp))
    spark.stop()


if __name__ == "__main__":
    main()
