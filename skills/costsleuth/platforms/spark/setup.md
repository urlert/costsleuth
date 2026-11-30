# Spark setup: getting event logs, read-only

The Spark module reads **event logs**: the files the Spark History Server reads. You need two things:
1. event logging switched on for the jobs you care about;
2. read access to where the logs land.

The agent never needs cluster credentials, and nothing here changes a running job.

## 1. Is event logging on?

Event logging is on by default on EMR, Dataproc and Glue (with the Spark UI option enabled), and in most managed Spark services. Elsewhere, the job needs:

```properties
spark.eventLog.enabled=true
spark.eventLog.dir=s3://<bucket>/spark-events/        # or gs://, abfss://, hdfs://, file:/
# Optional, recommended for big jobs: rolling files instead of one huge one (Spark 3.0+)
spark.eventLog.rolling.enabled=true
spark.eventLog.rolling.maxFileSize=128m
```

Turning it on is a configuration change for whoever owns the job. Spark 3.2+ compresses with zstd when compression is on, which the reader supports. Spark 3.0/3.1 used lz4 framing that only Spark can read: on those versions, leave `spark.eventLog.compress` off or set `spark.eventLog.compression.codec=zstd`.

**Make reports clearer:** label the steps in your code. Every job then carries a name in the log:
```python
spark.sparkContext.setJobDescription("load orders")   # PySpark
```
```scala
spark.sparkContext.setJobDescription("load orders")   // Scala
```

## 2. Get the log for one application

Copy it to a local temporary folder with read-only commands. Then point `sparklog.py` at the file, folder or zip.

| Where Spark runs | Where the logs are | Read-only command |
|---|---|---|
| **Any Spark with a History Server** | The History Server's REST API | `curl -fsSL -o app.zip "$SHS/api/v1/applications/<app-id>/logs"`, a zip of the application's logs |
| **EMR on EC2** | `hdfs:///var/log/spark/apps/` on the cluster; persistent application UIs in the console; S3 if `spark.eventLog.dir` points there | `aws s3 cp s3://<bucket>/<prefix>/<app-id> .`, or download from the persistent UI's History Server |
| **EMR Serverless / EMR on EKS** | S3, if monitoring is configured with an S3 log URI | `aws s3 cp --recursive s3://<bucket>/<prefix>/<app-id>/ ./<app-id>/` |
| **Dataproc** | `gs://<temp bucket>/<cluster-uuid>/spark-job-history/`, or the Persistent History Server's bucket | `gcloud storage cp gs://<bucket>/<path>/<app-id> .` |
| **Databricks (classic compute)** | Cluster log delivery (compute → Advanced options → Logging), under `<destination>/<cluster-id>/eventlog/` | `databricks fs cp -r dbfs:/cluster-logs/<cluster-id>/eventlog ./eventlog` (or the cloud path / Volume you chose) |
| **AWS Glue** | `--spark-event-logs-path` when "Spark UI" is enabled for the job | `aws s3 cp --recursive s3://<bucket>/<prefix>/ ./glue-logs/` |
| **Kubernetes (Spark operator, spark-submit)** | Wherever `spark.eventLog.dir` points (S3, GCS, a volume) | The cloud CLI's copy command |
| **Local / standalone** | `spark.eventLog.dir` (default `file:/tmp/spark-events`) | Just point at the file |

Notes:
- **Databricks:** cluster log delivery has to be set up before the run. One cluster's `eventlog` folder holds one Spark context: for a job cluster, that's one job run. For an all-purpose cluster, it's everything run on it, so name the time window you care about. Databricks serverless compute has no event logs.
- A log that ends with `.inprogress`, or a rolling folder without a final `appstatus` file, belongs to an application that's still running (or crashed). The reader handles it and says so.
- Rolling folders are named `eventlog_v2_<app-id>`. Copy the whole folder.

## 3. Least privilege

The person (or agent session) fetching logs needs only **read access to the log location**, not to the data or the cluster. For example, on AWS:

```json
{
  "Version": "2012-10-17",
  "Statement": [
    { "Effect": "Allow", "Action": "s3:ListBucket", "Resource": "arn:aws:s3:::<bucket>",
      "Condition": { "StringLike": { "s3:prefix": ["spark-events/*"] } } },
    { "Effect": "Allow", "Action": "s3:GetObject", "Resource": "arn:aws:s3:::<bucket>/spark-events/*" }
  ]
}
```

GCS: `roles/storage.objectViewer` on the log bucket. Databricks: read access to the log destination (a Volume or the cloud path), not workspace admin.

## 4. Treat event logs as sensitive

Event logs contain query plans with literal values from filters, the job's full Spark configuration (which sometimes includes keys or passwords), and error messages that can quote data. So:

- Keep them in a temporary local folder and delete them when you're done.
- Don't paste them into chats or tickets.
- Let `sparklog.py` read them. It prints only redacted summaries (see PLAYBOOK.md).

If a configuration in your jobs holds a credential, move it to a secret store. Spark redacts config keys matching `spark.redaction.regex` (by default, keys containing "secret", "password", "token" or "access.key") in the UI and event logs, but not values under other names.

## 5. Install

Nothing to install beyond Python 3.9+. For `.zstd` logs (Spark 4's default), use Python 3.14+, `pip install zstandard`, or the `zstd` command (`brew install zstd`, `apt install zstd`).
