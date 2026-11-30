# Spark test kit

## Offline tests

```bash
python3 -m unittest discover -s tests/spark -v
```

They run `sparklog.py` against real event logs in `fixtures/`, plus synthetic logs built in the test. They check:
- every input layout: plain, gzip, zstd, rolling folders, Databricks cluster-log folders, History Server zips;
- that each pattern SP1–SP10 fires on the inefficient app, and nothing fires on the clean app at the default thresholds;
- that no planted literal, absolute path, traceback, plan text or non-allowlisted config ever appears in any command's output.

The zstd fixtures need Python 3.14+, `zstandard` or the `zstd` command. Without them, those tests are skipped.

## Fixtures

| Fixture | Spark | Format | App |
|---|---|---|---|
| `spark43-inefficient/` | 4.3.0 | rolling folder, zstd (Spark 4 default) | `seed_jobs.py` |
| `spark43-clean/` | 4.3.0 | rolling folder, zstd | `seed_jobs.py --clean` |
| `spark35-inefficient.gz` | 3.5.10 | single file (gzipped here; Spark 3.5 writes it plain) | `seed_jobs.py` |
| `spark35-clean.gz` | 3.5.10 | single file, gzipped | `seed_jobs.py --clean` |

They come from local-mode runs (`local[4,3]`), so the times are seconds and the sizes are megabytes. The tests lower the check thresholds to match (`--min-seconds 0.1`, …). The synthetic test covers production-sized timings, several executors and lost executors.

## Regenerating them

`seed_jobs.py` runs one Spark application with ten deliberately inefficient steps. Its docstring lists which pattern each step should trigger. You need PySpark and a Java version it supports:

```bash
python3 -m venv /tmp/sparkenv && /tmp/sparkenv/bin/pip install pyspark pandas pyarrow
export PYSPARK_PYTHON=/tmp/sparkenv/bin/python      # workers must use the same Python as the driver
/tmp/sparkenv/bin/python tests/spark/seed_jobs.py --out /tmp/spark-events
/tmp/sparkenv/bin/python tests/spark/seed_jobs.py --out /tmp/spark-events --clean
python3 skills/costsleuth/platforms/spark/scripts/sparklog.py apps /tmp/spark-events
```

Spark 3.5 needs Java 8, 11 or 17. Spark 4.x needs Java 17 or later.

## On a real cluster

The most useful test is a real job:
1. Copy a slow job's event log (see `skills/costsleuth/platforms/spark/setup.md`).
2. Run `summary` and `checks` with the default thresholds, and judge whether the leads match what you know about the job.
3. Ask the agent to investigate it with the code repository open.

If a check is wrong, or something obvious is missed, please open an issue with `summary` output. It's already redacted, but read it before posting and remove any names you can't share.
