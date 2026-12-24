# Payment change feed plan

Use one Kafka topic named `payments` locally and on Amazon MSK. A Python producer will simulate change data capture from synthetic payments. Start with a single local partition. Keep the MSK endpoint and TLS configuration outside the event payload.

## Message contract

Key every record by its nonempty payment ID. Send a full UTF-8 JSON image for each change, including deletes. A DELETE is an application event with a complete value. A null Kafka value is invalid.

| Field | Required value |
| --- | --- |
| `id` | String matching the Kafka key |
| `eventTime` | UTC timestamp strictly increasing per ID for distinct changes |
| `op` | UPSERT or DELETE |
| `status` | SETTLED or DECLINED |
| `amountCents` | Positive integer in cents |
| `currency` | USD |

Enable idempotent production with acknowledgments from all in-sync replicas. Retry a failed send with the original key, timestamp and image. Preserve additional fields in bronze. Exclude malformed messages from silver and report rejection counts without logging raw payloads.

## Consumption and recovery

Spark Structured Streaming will read from the earliest retained offsets on initial startup. Resume from a dedicated S3 checkpoint prefix outside the Iceberg warehouse. Run one writer per checkpoint and retain Kafka history beyond the longest expected outage.

For each microbatch, persist bronze first. Resolve valid images by newest event time per ID before the silver MERGE. Ignore older changes and exact retries. Flag conflicting images at the same timestamp for investigation. Preserve the silver deletion marker when an older UPSERT arrives.

On transient failure, restart with the original checkpoint. Stop on missing offsets and reconcile retained history with bronze before rebuilding. Recreating the topic can reuse offsets, so treat it as a new source with a distinct checkpoint and bronze identity.

## Recovery drill

Interrupt the job after bronze commits. Restart, replay a duplicate, send a delete and then deliver a stale update. Verify one bronze row per source coordinate, one silver delete marker, no active gold row and resumed checkpoint progress.
