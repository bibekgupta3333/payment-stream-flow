# Airflow and observability runbook

## Run locally

Start Kafka, the monitoring profile and the Spark stream as described in the [README](../README.md). From the repository root, run `scripts/local-airflow.sh setup` once. This uses the Airflow 3.1.7 release constraints, a separate Python 3.11 environment, a one-slot maintenance pool and SQLite under `.local/`. Leave the root environment installed with all extras.

For a deterministic check after ingesting data, run these commands in order.

```sh
export PUSHGATEWAY_URL=http://127.0.0.1:9091
scripts/local-airflow.sh dags test detect_silver
scripts/local-airflow.sh dags test publish_payments
scripts/local-airflow.sh dags test detect_silver
```

The final detector should skip until silver changes again. For continuous scheduling, run `scripts/local-airflow.sh standalone` on a private developer machine. Use the credentials printed locally. Enable detect_silver and publish_payments in the UI, then produce another payment. Leave scheduled cleanup paused until retention has been reviewed. Do not run manual gold jobs alongside the scheduler.

## Asset publication

```mermaid
flowchart TD
    Poll[Detector every two minutes] --> New{Unpublished silver snapshot?}
    New -->|No| Skip[Skip outlet task]
    New -->|Yes| Asset[Emit silver asset]
    Asset --> Run[Start one gold run and pin latest input]
    Run --> DQ{Quality checks pass?}
    DQ -->|No| Alert[Hold publication and alert]
    DQ -->|Yes| Merge{Gold changes?}
    Merge -->|No| Cursor[Advance publication cursor]
    Merge -->|Yes| Commit[Commit gold with source snapshot ID]
    Commit --> Push[Push publication metrics]
    Push -->|Success| Cursor
    Push -->|Failure| Retry[Recover metrics from committed snapshot]
    Retry --> Push
```

Use [Airflow 3 asset scheduling](https://airflow.apache.org/docs/apache-airflow/stable/authoring-and-scheduling/asset-scheduling.html). The proposed detector checks Glue every two minutes. Gold has only the silver asset as its schedule.

1. Resolve the current silver Iceberg snapshot from Glue and its metadata file. Compare its identity with the last published silver snapshot in a durable Airflow Variable. Snapshot IDs are opaque. Never sort them numerically.
2. Skip the outlet task if there is no snapshot or it is already published. On a change emit the silver asset with the snapshot ID. A detector failure must leave publication state untouched.
3. Limit gold to one active run. Re-read the latest snapshot on start, coalesce duplicate events and pin the input. Run [DQ checks](database.md) before the merge. On validation failure gold stays unchanged. Inspect the failed snapshot in the logs. Pause publication if a persistent defect would keep triggering retries.
4. Store the source ID in the gold snapshot summary on commit. Keep a small publication record with the source, gold snapshot ID, commit time and metric inputs for recovery. On restart check this summary before rewriting. For a no-op merge mark the source checked without emitting a new latency sample.
5. Push metrics and then advance the durable cursor. Retry a lost push using the committed snapshot summary. Retry transient failures twice with backoff. A later detector pass can recover a missed event.

## Independent maintenance DAGs

Use one maintenance pool slot. Run in UTC. These are starting policies for synthetic data. Confirm read duration and recovery requirements before destructive work.

| DAG | Cadence | Guard and evidence |
| --- | --- | --- |
| Compact | Daily 01:00 | Inspect small files first. Rewrite only affected tables. Compare row counts and settlement totals before and after at equivalent source versions. |
| Expire snapshots | Sunday 03:00 | Retain at least seven days and five recent snapshots per table. Protect snapshots needed for active reads, retries and audit. Report retained IDs. |
| Inspect orphans | Sunday 05:00 | Dry run under each table location with a seven-day minimum age. Exclude checkpoints. Require review, no active writers and a fresh candidate check before deletion. |

Retry write conflicts against refreshed metadata. Do not roll back a table automatically after a concurrent commit. Pause maintenance if the detector is behind or recovery is in progress.

## Prometheus and Grafana

```mermaid
flowchart TD
    A[Replay event time] --> P[Gold publisher]
    B[Snapshot commit time] --> P
    P -->|p95 and sample size| G[Pushgateway]
    G -->|Scrape every 15 s| M[Prometheus]
    M --> D[Grafana]
    M --> F[FastAPI summary]
```

**Target** — During active replay, the latest eligible gold publication should have p95 latency under 3,600 seconds. This is a per-publication objective for the demo. Preserve the sequence of observations for the final report.

- Measure one changed active version per ID. Subtract its UTC replay event time from the Iceberg gold snapshot commit time. Exclude retries, unchanged rows and deletes. Count deletions separately and verify removal through Trino. Flag negative durations as clock errors.
- For N eligible rows sort durations ascending and select rank ceil(0.95 × N), starting at one. For 100 rows use the 95th. Push this gauge as `payment_gold_freshness_seconds` with sample size and commit timestamp through a stable Pushgateway job group. For zero eligible rows report no new p95. Keep the previous sample timestamp unchanged.
- Prometheus scrapes every 15 seconds. Use fixed environment and job labels. Keep payment and snapshot IDs out of metrics. Grafana shows a time series with the one-hour line, sample size, last eligible commit, rejected rows, consumer lag and DAG status. Show last push time separately from commit time.
- At 3,600 seconds or more mark the batch over target. Suppress a green verdict if the last eligible commit is older than ten minutes during active replay. Alert on backlog without progress, a missing scrape or a failed quality check. Inspect last ingest time to distinguish an intentionally paused source.

## Triage

Compare the producer acknowledgement time with Kafka lag. Inspect checkpoint progress and executor eviction next. Compare the silver snapshot to the Airflow cursor and inspect quality logs. If gold committed, verify Trino visibility, then check the Pushgateway and Prometheus scrape. Record the root cause, recovery timestamps, sample count and dashboard capture before making any performance claim.
