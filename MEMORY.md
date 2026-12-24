# Project memory

- Display name is **Paymnet Stream Flow** as requested. Keep the GitHub slug `payment-stream-flow`.
- Latest scope is documentation only. Python is the primary language. Reuse Spring-style separation of responsibilities without adding a Java service.
- Choose synthetic full-image CDC, Kafka/MSK, Spark 4, self-managed Iceberg v3 on S3, Glue, Airflow 3 and Trino. Keep FastAPI private.
- The p95 target is under one hour for changed active versions per eligible publication. No deployed environment or performance evidence exists yet.
- Next implementation unit is WBS 2.1. Validate the pinned dataset and local runtime compatibility before adding a broker. Before phase 3, confirm EKS access, MSK authentication, version compatibility, budget and teardown ownership.
- Keep Mermaid diagrams in the relevant guides. WBS chart days are illustrative. Preserve the text wireframes for layout details.
