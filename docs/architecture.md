# Architecture

The demo answers one question. After a correction or deletion, how soon can an analyst query the right payment state? Start with 100 synthetic events and one writer per table. Keep the producer interface small enough to run on a laptop.

## Data and control flow

```mermaid
flowchart TD
    HF[Hugging Face replay] --> K[Kafka / Amazon MSK]
    API[FastAPI demo] --> K
    K --> S[PySpark 4 stream on EKS]
    S --> B[Bronze · raw and VARIANT]
    S --> C[S3 checkpoint]
    B -->|Valid changes| V[Silver · latest state]
    V -.->|Glue snapshot change| A[Airflow 3 silver asset]
    A -.->|Start job| P[PySpark quality checks]
    V -->|Pinned snapshot| P
    P -->|Pass| G[Gold · active payments]
    G --> T[Trino queries]
    G -.->|Commit timing| M[Prometheus via Pushgateway]
    M --> D[Grafana and console]
```

All three tables share one catalog and warehouse. Spark owns data changes. Airflow coordinates publication and maintenance. Trino reads committed snapshots. Spark checkpoints track processing progress independently of the table metadata.

## Deployment boundaries

| Concern | Laptop target | EKS target |
| --- | --- | --- |
| Ingress | Private FastAPI and one Docker Kafka broker | Internal FastAPI and existing MSK |
| Storage | Hadoop catalog with a local JDBC pointer for Trino and durable checkpoint | S3 warehouse, Glue and separate S3 checkpoint |
| Processing | Local PySpark, manual gold or Airflow asset | Spark drivers scheduled on EKS, Airflow asset activation |
| Observation | Receipts, Trino and optional monitoring profile | Trino reconciliation, Grafana and freshness summary |

Local acceptance proves deterministic changes and restart behavior. The cloud exercise must independently qualify IRSA, asset delivery, Spot recovery and shared catalog reads. Never copy local checkpoints to EKS.

## Scope

Use USD only. Model CDC with complete synthetic change images. A database log connector, money movement, fraud prediction, public login, multi-region failover and a second SQL engine are outside the three phases. No assumption of one transaction across Kafka and all tables. Each step must tolerate a replay.
