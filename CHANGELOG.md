# Changelog

## Phase 2 · Local delivery

- Added the accessible receipt console, repeatable replay manifests and broker authentication.
- Verified interrupted writes, late changes, conflict reporting and publication retry without duplicated settlements.

## Phase 2 · Monorepo scaffold

- Added the FastAPI preview, shared payment model, pinned dataset reader and Docker Kafka broker.
- Added PySpark streaming, local Iceberg tables, a quality gate and a shared SQL summary.
- Added Airflow, EKS, Trino, Terraform and monitoring examples for later integration.

## Documentation update

- Added nine Mermaid diagrams covering architecture, runtime behavior, lake tables, operations, recovery and the delivery sequence.

## Phase 1 · Documentation

- Planned a Python payment lakehouse and selected a synthetic Hugging Face replay source.
- Defined Kafka and Iceberg contracts, recovery scenarios, quality checks and Trino acceptance.
- Designed the operator console, EKS deployment, maintenance DAGs and freshness monitoring.
- Split the project into three reviewable phases. Implementation and cloud testing remain pending.
