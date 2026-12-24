# Architecture

The demo answers one question. After a correction or deletion, how soon can an analyst query the right payment state? Start with 100 synthetic events and one writer per table. Keep the producer interface small enough to run on a laptop.

## Data and control flow

```text
Hugging Face test split → Python replay ─┐
Browser → FastAPI → demo generator ──────┴→ Kafka / MSK  payments
                                                  ↓
                                      PySpark 4 streaming on EKS
                                      ├─ S3 stream checkpoint
                                      ├─ Iceberg v3 bronze · raw and VARIANT
                                      └─ Iceberg v3 silver · latest state
                                                     ↓ Glue pointer change
                               Airflow 3 detector → silver asset
                                                     ↓
                                     PySpark checks → gold commit → Trino
                                                     ↓
                              Pushgateway → Prometheus → Grafana / FastAPI
```

All three tables share one catalog and warehouse. Spark owns data changes. Airflow coordinates publication and maintenance. Trino reads committed snapshots. Spark checkpoints track processing progress independently of the table metadata.

## Deployment boundaries

| Concern | Laptop target | EKS target |
| --- | --- | --- |
| Ingress | Private FastAPI and one Docker Kafka broker | Internal FastAPI and existing MSK |
| Storage | Mounted warehouse, local Iceberg catalog and durable checkpoint | S3 warehouse, Glue and separate S3 checkpoint |
| Processing | Local PySpark, manually invoke gold for repeatable tests | Spark drivers scheduled on EKS, Airflow asset activation |
| Observation | Receipts and recorded test timings | Trino reconciliation, Grafana and freshness summary |

Local acceptance proves deterministic changes and restart behavior. The cloud exercise must independently qualify IRSA, asset delivery, Spot recovery and shared catalog reads. Never copy local checkpoints to EKS.

## Scope

Use USD only. Model CDC with complete synthetic change images. A database log connector, money movement, fraud prediction, public login, multi-region failover and a second SQL engine are outside the three phases. No assumption of one transaction across Kafka and all tables. Each step must tolerate a replay.
