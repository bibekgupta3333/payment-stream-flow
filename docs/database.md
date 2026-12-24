# Payment lake storage plan

A PySpark 4 job will write three Iceberg format v3 tables under one S3 warehouse. AWS Glue will hold the `payments` namespace and catalog pointers. Start with unpartitioned tables for the small demo. Spark will own writes and Trino will have read-only access.

## Table contracts

```mermaid
erDiagram
    BRONZE }o..o| SILVER : "valid changes resolve by ID"
    SILVER ||..o| GOLD : "latest active image"
    BRONZE {
        string topic PK
        int partition PK
        long offset PK
        string key
        string raw
        variant payload
        timestamp ingested_at
        string validation_error
    }
    SILVER {
        string id PK
        long amount_cents
        string currency
        string status
        timestamp event_time
        string op
    }
    GOLD {
        string id PK
        long amount_cents
        string currency
        string status
        timestamp event_time
        long settlement_cents
        timestamp published_at
    }
```

Keys describe logical uniqueness enforced by the jobs. Relationships show lineage after publication catches up. Rejected changes have no silver image and deleted IDs have no gold row.

| Table | Grain | Planned fields and behavior |
| --- | --- | --- |
| `bronze` | One Kafka record per topic, partition and offset | Keep the key, raw value, ingestion timestamp, parsed Spark `VARIANT` payload and any validation error. Preserve malformed records for diagnosis. |
| `silver` | Latest valid full image per payment ID | Store `id`, `currency`, `status` and `op` as strings, `amount_cents` as a positive 64-bit integer and `event_time` as a UTC timestamp. Keep DELETE images to prevent resurrection on replay. |
| `gold` | One active payment per ID | Keep silver fields except `op`. Add `settlement_cents` equal to the amount for SETTLED and zero for DECLINED. Set UTC `published_at` when publishing a changed version. Preserve it on retries. |

## Publication and recovery

1. Apply the [Kafka contract](kafka.md). MERGE bronze by source coordinates and silver by ID. These are separate atomic commits. Reprocessing the same batch must repair a missed silver commit.
2. Have Airflow 3 react to a silver asset update. Pin the silver snapshot for both quality checks and publication. Serialize gold writers and skip superseded snapshots.
3. Check unique IDs, complete images, allowed values and valid event times. Fail before changing gold if any check fails. Record the offending snapshot and retry transient catalog failures with bounded backoff.
4. Atomically replace the small gold table with active versions. Preserve publication times for unchanged rows. Record the source snapshot only after success. Measure freshness from event time to actual gold snapshot commit time for changed active rows.

## Trino acceptance

Verify the selected Trino release can read v3 gold through the same Glue catalog. Query one synthetic ID after settlement, decline and deletion. Expect the original amount, then zero settlement, then no row. Compare active counts and settlement totals against the corresponding silver snapshot. Repeat after compaction. Treat incompatible reader versions as a failed check.
