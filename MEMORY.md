# Project memory

- The Spark Spot pool defaults to 8 vCPUs based on the Ohio quota check. Reduce the limit if other workloads share the quota.

- Use the [Helm runbook](infra/README.md). Keep the stream Job separate from API upgrades. Shared EKS add-ons have independent Terraform state and default to an empty selection.

- Display name is **Payment Stream Flow**. Keep the GitHub slug `payment-stream-flow`.
- Use a single Python monorepo for all workloads. Python is the primary language. Reuse Spring-style separation of responsibilities without adding a Java service.
- Choose synthetic full-image CDC, Kafka/MSK, Spark 4, self-managed Iceberg v3 on S3, Glue, Airflow 3 and Trino. Keep FastAPI private.
- The p95 target is under one hour for changed active versions per eligible publication. The local 100-row publication measured 20.25 seconds. Cloud acceptance remains open.
- Local phase complete. Before AWS deployment, confirm EKS access, MSK authentication, version compatibility, budget and teardown ownership.
- Keep Mermaid diagrams in the relevant guides. WBS chart days are illustrative. Preserve the text wireframes for layout details.
- Run from the repository root with uv. Spark workers use the driver interpreter locally. Keep microbatch views in the batch session and avoid catalog caching across sessions.
- Kafka, local Spark and Iceberg have been exercised. The scheduler triggered gold locally. Local Trino and monitoring passed. Use the constrained Airflow environment to avoid incompatible dependency versions. Conflicting same-time changes stay in bronze.
- Run `make setup` once and `make check` for offline regressions. Use `make doctor` and `make check-infra` for local infrastructure checks. They do not verify AWS access.
- Run local helpers from `scripts/` and Terraform from `infra/terraform/`. Docker still installs Spark submission files at `/opt/payments/infra/`.
