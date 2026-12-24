# System behavior

## Local API

[apps/api.py](../apps/api.py) serves HTML to browsers and JSON to API clients. GET / lists receipts, POST /demo generates a payment and POST /payments accepts a full change. Use /docs for the interactive form. Local mode records receipts without a broker. Kafka mode waits for acknowledgement. The console reads Prometheus when configured.

## Operator requests

| Request | Behavior | Failure handling |
| --- | --- | --- |
| GET / | Render the last 30 acknowledged demo changes, newest first, and the latest gold metric. Accept an optional status filter. | Render each section independently. A monitoring timeout must leave the receipts usable. |
| POST /console/demo | Generate a payment ID and UTC timestamp, publish the full image and redirect to its receipt after Kafka acknowledges it. | Reject invalid forms. On a broker timeout show an uncertain result and ask the operator to check before retrying. |
| GET /health | Report process liveness without querying the lake. | Keep broker readiness separate so a broker outage does not cause restart loops. |

Keep the demo internal with one web replica. Use same-origin form protection and limit submissions. Receipt history is process-local and resets on restart. CLI replay publishes directly through the same Python producer service. Its events are visible through lake queries, outside the web receipt history.

## Processing sequence

```mermaid
sequenceDiagram
    actor User
    participant API as FastAPI
    participant K as Kafka
    participant S as Spark
    participant I as Iceberg
    participant A as Airflow
    User->>API: Send demo payment
    API->>K: Publish keyed change
    K-->>API: Broker ack
    API-->>User: Show producer receipt
    S->>K: Poll records
    K-->>S: Microbatch
    S->>I: Write both layers
    I-->>S: Both committed
    S->>S: Advance checkpoint
    A->>I: Check Glue
    A->>S: Run gold
    alt Quality checks pass
        S->>I: Merge gold and record source
        S-->>A: Report success
    else Quality checks fail
        S-->>A: Report failure
    end
```

1. The producer validates the [message contract](kafka.md) and sends the ID as the partition key. A receipt confirms broker acknowledgement only.
2. Spark starts with a proposed 30-second microbatch interval. Parse JSON with a tolerant VARIANT parser, retain raw input and mark malformed envelopes. A failed validation must never clear a previous valid silver row.
3. Persist bronze and reconcile silver as described in the [storage plan](database.md). Let Structured Streaming advance checkpoint progress only after both writes succeed.
4. Airflow compares the latest silver snapshot with the last successfully published source. Publish a silver asset event when work remains. The consumer pins a snapshot, checks quality and commits gold.
5. Record the source snapshot and publication metrics. Trino queries the same gold snapshot after metadata refresh. Record query visibility separately from commit latency.

## Failure scenarios

| Injection | Required observation |
| --- | --- |
| Same payment with an extra nested field | Bronze retains it. Typed silver and gold remain queryable. |
| Crash between bronze and silver | Restart repairs silver. Bronze retains one row per original Kafka coordinate. |
| A later delete followed by an old settlement | Silver keeps its delete marker. Gold stays empty for that ID. |
| Silver changes while gold is running | The current run uses a fixed snapshot. The next detector pass catches the newer version. |
| Quality gate fails | Previous gold stays available. Surface the snapshot and reason. Resume after correcting the input. |
| Gold succeeds but metric push fails | Retry publication of metrics for the same snapshot without changing settlement or measuring from retry time. |

The [wireframe](wireframe.md) translates these states into operator actions. A failed reader check blocks the demo even if the writer reports success.
