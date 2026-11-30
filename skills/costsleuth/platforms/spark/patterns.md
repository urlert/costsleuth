# Spark inefficiency patterns

Each pattern lists the `sparklog.py` output that points to it, how to confirm it, the fix (with its rollback), and how to estimate the time and money saved. `checks` flags candidates. **Confirm before you report.**

Notation: `wall` is a stage's or run's duration; `cores` is executor cores available at the time; `P` is the price per core-hour; `R` is runs per month. On a fixed-size cluster, time saved per run × all allocated cores × `P` × `R` is the monthly saving (PLAYBOOK.md, "Price"). With dynamic allocation, use the cores actually held during that time (lower).

Fixes are given as Spark config or code. Apply config where the team manages it: spark-submit arguments, the job definition (JSON, Terraform, orchestrator), or `spark.conf.set` in the code. The rollback is the previous value (from `summary.config` or the SQL execution's `configs`), or reverting the commit.

| ID | Pattern | Typical gain |
|---|---|---|
| SP1 | Skewed stage (one task does most of the work) | Often the biggest single speedup |
| SP2 | Memory pressure: spill and GC | Moderate; also fewer failures |
| SP3 | Too many tiny tasks, or too few big ones | Moderate |
| SP4 | Small files read or written | Moderate, and compounds downstream |
| SP5 | Full scan of a partitioned table | Large when the filter is selective |
| SP6 | Join strategy: nested-loop/cartesian, or sort-merge where broadcast fits | Large for nested loops |
| SP7 | Python UDFs and PySpark RDD code | Moderate to large |
| SP8 | Driver-bound time: executors wait for the driver | Large, and invisible in stage views |
| SP9 | Executors allocated but idle | Money more than time |
| SP10 | Failures, retries and lost executors | Wasted work plus reliability |

## SP1. Skewed stage

**Symptoms:** `stages --sort skew` or `checks` shows `skew` (slowest task ÷ median) above 5, with a slowest task of minutes. `check` says "data skew" when the slowest task also read several times the median data, or "straggler" when it didn't.

**How to confirm:**
- `stage <id>`: in `distribution`, `shuffle_read_mb` or `input_mb` has a `max` far above `p95`, and `slowest_tasks` has 1–3 outliers.
- `sql <id>`: the operator after the shuffle is a join, aggregation or window on the skewed key. Look for `AQEShuffleRead` with `skewed_splits`: if present, AQE already split it (and the remaining skew is elsewhere).
- Read the code for the key. Common causes: nulls or a default value (`''`, `0`, `-1`, `'unknown'`) in the join key, or one huge customer or tenant.
- A **straggler** (same data, slower) points at a node, GC or spill (SP2), not the data.

**Fix:**
- Skewed **joins** (Spark 3.2+): make sure AQE skew handling is on. It's on by default; check `config` and the SQL execution's `configs`.
  ```properties
  spark.sql.adaptive.enabled=true
  spark.sql.adaptive.skewJoin.enabled=true
  # Rollback: the previous values from summary.config
  ```
  It splits only sort-merge and shuffled-hash join inputs. Aggregations and windows aren't handled.
- **Null or default keys:** filter them out before the join and union them back, or join them separately.
- **Hot keys in aggregations or windows:** salt the key (aggregate on `(key, salt)` then on `key`), or handle the top keys separately.
- If the small side fits in memory, broadcast it (SP6): no shuffle, no skew.

**Time and money:** `checks` gives `time_at_stake_s` = stage `wall` − the stage's task time spread evenly over its cores. That's the upper bound. Use `low = 0.5 × time_at_stake`, `high = 0.8 × time_at_stake`. Money per month = time saved × allocated cores × `P` × `R`.

**Watch out for:** Salting changes results for non-additive aggregates (`count distinct`, percentiles). Check the logic. Don't "fix" a straggler with salting.

## SP2. Memory pressure: spill and GC

**Symptoms:** a stage with `spill_disk_gb` above about 1 GB (or above its `shuffle_read_gb`), `tasks_spilling` across many tasks, or a `gc_share` above 0.15.

**How to confirm:**
- `stage <id>`: is the spill in a few tasks (then it's skew: SP1) or most of them (partitions too big for the memory per task)?
- `sql <id>`: which operator spills (`Sort`, `Window`, `SortMergeJoin`, aggregate `spill_mb`)?
- Memory per task = executor memory × `spark.memory.fraction` (0.6 by default) ÷ executor cores.

**Fix (in order of preference):**
- **More, smaller partitions** for the spilling shuffle: raise `spark.sql.shuffle.partitions`, or let AQE size them (`spark.sql.adaptive.advisoryPartitionSizeInBytes`, 64 MB by default).
- **More memory per task:** fewer cores per executor at the same memory (`spark.executor.cores`), or more executor memory.
- For a high GC share with little spill: big objects or caching in the JVM. Check for `collect_list`/`collect_set` over large groups, wide rows, or large broadcast variables.
```properties
spark.sql.shuffle.partitions=<shuffle read GB × 1000 / 128, rounded>
# Rollback: spark.sql.shuffle.partitions=<previous value>
```

**Time and money:** hard to predict. Report spill as a performance fix with `low = 0` unless the same job has a run without spill to compare with. Use `high = 0.3 × stage wall`.

**Watch out for:** More memory per executor costs money if it means bigger instances. Prefer repartitioning first.

## SP3. Too many tiny tasks, or too few big ones

**Symptoms:**
- **Too many:** a stage with tasks far above cores (4× or more) and a median task under about 100 ms. Usually a fixed `spark.sql.shuffle.partitions` (200 by default) with AQE off, or reading many small files (SP4). `time_not_running_share` shows how much task time went to scheduling and deserialization rather than running.
- **Too few:** a long stage with fewer tasks than half the cores. Usually `coalesce(1)`/`repartition(1)`, a window without `partitionBy`, an unsplittable input (one `.gz` file is one task), or a JDBC read with no partitioning.

**How to confirm:** `stage <id>`: `tasks`, `cores`, and the duration distribution. For too few, find the cause in the code or in `sql <id>` (an `Exchange` to `SinglePartition`, `Window` without partition keys, a single-file scan).

**Fix:**
```properties
# Too many: let AQE coalesce small partitions (Spark 3.2+ defaults; check summary.config)
spark.sql.adaptive.enabled=true
spark.sql.adaptive.coalescePartitions.enabled=true
# Rollback: the previous values
```
- Too few: remove `coalesce(1)`/`repartition(1)` before heavy work (coalesce only right before writing, if one file is really required). Add `partitionBy` to windows. Split or recompress unsplittable inputs (use a splittable format like Parquet, or bzip2 for text). Partition JDBC reads (`partitionColumn`, `numPartitions`).

**Time and money:** `time_at_stake_s` from `checks`. Too many: `low = 0.3 × at_stake`, `high = 0.7 × at_stake`. Too few: `low = 0.5 × at_stake`, `high = 0.8 × at_stake`.

**Watch out for:** One output file may be a downstream requirement. Ask before removing a final `coalesce(1)`.

## SP4. Small files read or written

**Symptoms:** `checks` reports "Small files read" (a scan's average file size below 32 MB over hundreds of files) or "Small files written" (`written_files` with a small average, often with `dynamic_partitions`).

**How to confirm:** `sql <id>`: the scan's `files` and `read_mb`, or the write's `written_files`, `written_mb` and `dynamic_parts`. Writing is the cause; reading is the symptom. Find which job writes the table.

**Fix:**
- **When writing:** repartition by the output partition columns before writing, so each partition gets a few large files:
  ```python
  df.repartition("dt").write.partitionBy("dt").parquet(path)
  # Rollback: remove the repartition
  ```
  Or use `spark.sql.files.maxRecordsPerFile` to cap file size, and the table format's optimized writes (e.g. `delta.autoOptimize.optimizeWrite`) where available.
- **Existing tables:** compact them (Delta `OPTIMIZE`, Iceberg `rewrite_data_files`, or a rewrite job).
- When reading many small files is unavoidable, raise `spark.sql.files.maxPartitionBytes` so each task packs more of them.

**Time and money:** savings show up in every job that reads the table. Count the readers before estimating. A scan's time is roughly per-file overhead × files plus bytes ÷ throughput. Use `low = 0.2`, `high = 0.5` × the scan stage's wall time per reader, at Low confidence.

**Watch out for:** Compaction itself costs compute. Schedule it, don't run it after every write.

## SP5. Full scan of a partitioned table

**Symptoms:** `checks` reports "Partitioned table read without a partition filter": a scan with `partitions_read` > 1, an empty `partition_filter_columns`, and a large `read_gb`.

**How to confirm:**
- `sql <id>`: the scan's `data_filter_columns` show what the query actually filters on. If one of them is (or maps to) a partition column, the filter isn't reaching the scan: a function on the column (`to_date(ts) = …`), a type mismatch, or a filter applied after a join or a UDF.
- Read the code: does the job need all partitions? A daily job reading two years of history to keep one day is the classic case.

**Fix:** filter directly on the partition column, with the same type and no function on the column, as early as possible:
```python
spark.read.table("db.events").where(F.col("dt") == run_date)
# Rollback: revert the commit
```
For tables partitioned on the wrong column, consider re-partitioning or clustering (Delta liquid clustering or Z-order, Iceberg sort order) on the column the jobs filter by.

**Time and money:** `saved ≈ scan time × (1 − partitions needed ÷ partitions_read)`. Confidence High when the needed partitions are known from the code.

**Watch out for:** Late-arriving data. A job may read several days on purpose to pick up late records. Ask.

## SP6. Join strategy

**Symptoms:**
- A `BroadcastNestedLoopJoin` or `CartesianProduct` (`checks`, or `flags` in `sql`): every row compared with every row.
- A `SortMergeJoin` where one input's shuffle is below `--broadcast-mb` (`small_side_mb`): two full shuffles where a broadcast would do.

**How to confirm:**
- Nested loop: find the join condition in the code. It's usually a non-equality condition (ranges, `between`, `like`, an `or`) or a missing join key. Check `output_rows` against the inputs.
- Sort-merge: `sql <id>` shows both inputs' `Exchange` `data_mb`. Check `autoBroadcastJoinThreshold` in the evidence (`-1` means broadcasting is switched off).

**Fix:**
- Range joins: add an equality condition on a bucketed range (e.g. join on `floor(x / 10)` as well as the range), or use the platform's range-join hint where it has one.
- Broadcast the small side:
  ```python
  big.join(F.broadcast(small), "k")
  # or raise spark.sql.autoBroadcastJoinThreshold (default 10 MB) to the small side's size plus a margin
  # Rollback: remove the hint, or restore the previous threshold
  ```

**Time and money:** for a broadcast: the shuffle and sort time of the big side, from its stages' wall time. Use `low = 0.3`, `high = 0.6` × the join's stages. For a nested loop, often most of the stage: `low = 0.5`, `high = 0.9`.

**Watch out for:** Broadcasting builds the table on the driver and copies it to every executor. Keep broadcasts well under the driver's memory and `spark.driver.maxResultSize`. A table that's small today may grow.

## SP7. Python UDFs and PySpark RDD code

**Symptoms:** a SQL execution with `Python: BatchEvalPython` (row-at-a-time, pickled), `ArrowEvalPython` (Arrow-batched, still a Python call per row for a plain UDF), or pandas operators (`FlatMapGroupsInPandas`, `MapInPandas`). Or `PySpark RDD API`: stages with `PythonRDD` (`rdd.map(lambda …)`, `rdd.foreach`).

**How to confirm:** `sql <id>`: the UDF operator's `rows` and the SQL execution's `task_time_s`. Read the UDF's code. Most UDFs re-implement something Spark has built in (string cleaning, date parsing, `case when`, regex, JSON).

**Fix (in order):**
- Replace the UDF with built-in functions (`F.upper`, `F.regexp_replace`, `F.to_date`, `F.when`, `F.from_json`, …). They run in the JVM with code generation.
- If Python is really needed: a vectorized `pandas_udf`, or Arrow-optimized UDFs on Spark 3.5+ (`useArrow=True`, or `spark.sql.execution.pythonUDF.arrow.enabled=true`). Recent Spark 4 releases already use Arrow for plain UDFs (`ArrowEvalPython` in the plan), so there the gain comes from built-ins or `pandas_udf`.
- Replace RDD code with DataFrame operations.

**Time and money:** depends on the UDF. Built-ins are typically several times faster than row-at-a-time Python. Use `low = 0.3`, `high = 0.7` × the task time of the UDF's stages, divided across the cores.

**Watch out for:** Built-ins can differ in edge cases (nulls, time zones, regex flavors). Test against a sample of real output.

## SP8. Driver-bound time

**Symptoms:** `time.driver_only_share` above about 0.2: stretches with no Spark job running. `checks` lists the `largest_gaps` with the jobs before and after each, plus `jobs_under_1s` and `result_to_driver_mb`.

**How to confirm:** look at the code between the jobs around each large gap. Common causes:
- `collect()` or `toPandas()` followed by work in plain Python or pandas;
- a loop that runs many small Spark jobs one after another (`jobs_under_1s` high), e.g. one `count()` per table or per day;
- `time.sleep`, polling, or calls to external services (APIs, databases) from the driver;
- driver-side file listing or schema inference on many files (gaps right before a scan);
- the startup gap before the first job (session start, imports). Normal unless it's large.

**Fix:**
- Keep work in Spark: replace `collect()` + Python logic with DataFrame operations. Write results instead of collecting them.
- Batch the loop into one job (union the inputs, `groupBy` the loop variable), or submit independent jobs from a thread pool so they run concurrently.
- Move slow external calls out of the Spark application, or run them in parallel with Spark work.
- Supply a schema instead of inferring it; avoid listing huge directories.

**Time and money:** the gaps are pure waiting. On a fixed cluster, every gap second bills all executors: `high = gap time × allocated cores × P`. Use `low = 0.5 × high` unless the fix removes the gap entirely (e.g. a `sleep`).

**Watch out for:** Some driver work is necessary (planning, committing output). Don't count the last few seconds of a run or ordinary commits.

## SP9. Executors allocated but idle

**Symptoms:** `utilization.utilization` below 0.5 with idle core-hours above `--min-idle-core-h`. Often together with SP8 (executors held through driver gaps) or SP1 (all executors waiting for one task).

**How to confirm:**
- `dynamic_allocation` in the evidence: if it's off, the executor count is fixed for the whole run.
- `apps` across several runs: is it consistent, or one bad run?
- Compare the peak need with the allocation: the largest stage's tasks vs. `max_cores`.

**Fix:**
```properties
spark.dynamicAllocation.enabled=true
spark.dynamicAllocation.shuffleTracking.enabled=true   # or the external shuffle service
spark.dynamicAllocation.minExecutors=<small>
spark.dynamicAllocation.maxExecutors=<current executor count>
# Rollback: spark.dynamicAllocation.enabled=false (and the previous executor settings)
```
Or right-size a fixed cluster (fewer or smaller executors), or turn on the platform's autoscaling. Fix SP8 and SP1 first. They're often the reason the executors sit idle.

**Time and money:** money, not time: `idle_core_h × P × R`. Dynamic allocation recovers only part of it (executors stay for `executorIdleTimeout` and while they hold shuffle data). Without a simulation, use `low = 0.3`, `high = 0.7` × idle cost.

**Watch out for:** Scaling up again takes time. A job that needs all its executors in short bursts may slow down. Streaming jobs need different settings.

## SP10. Failures, retries and lost executors

**Symptoms:** `failed_tasks`, `stage_retries` or failed jobs in `summary.work`; "Executors lost" with `by_kind` = `memory`, `decommissioned/preempted` or `heartbeat timeout`; `checks` gives `wasted_task_s` and a redacted `sample_error`.

**How to confirm:**
- `stage <id>`: `failures.by_reason` and `samples`. `ExceptionFailure` is an error in the code or the data. `ExecutorLostFailure` and `FetchFailed` mean infrastructure or memory. A retried stage attempt (`12.1`) redoes the whole stage.
- Memory kills (YARN "exceeding physical memory limits", Kubernetes `OOMKilled`, exit code 137) almost always mean the off-heap overhead is too small. PySpark workers use overhead memory.
- Spot or preemptible nodes: losses cluster in time and redo shuffle stages.

**Fix:**
- Memory kills: raise `spark.executor.memoryOverhead` (or `spark.executor.memoryOverheadFactor`), set `spark.executor.pyspark.memory` for PySpark, or reduce cores per executor. Rollback: the previous values.
- Recurring data errors: fix or quarantine the bad records rather than letting tasks fail and retry.
- Spot losses: enable decommissioning (`spark.decommission.enabled=true`, plus `spark.storage.decommission.*`) so shuffle data migrates, or keep shuffle-heavy stages on on-demand nodes.

**Time and money:** wasted work = `wasted_task_s` (failed tasks) + the task time of failed stage attempts. Money = wasted core-hours × `P` × `R` (High confidence when the failures recur). Add the time saved on the critical path when a retried stage was on it.

**Watch out for:** A job that "always succeeds in the end" can hide a lot of retries. That's waste even when nobody notices.
