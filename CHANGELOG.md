# Changelog

## Personal demo

- Reduced the Spot pool from 8 to 2 vCPUs and configured one 500m CPU executor request per Spark job.

## Spot capacity

- Reduced the Karpenter pool default from 16 to 8 vCPUs to fit the observed Standard Spot quota in us-east-2.

## Helm and EKS preparation

- Replaced standalone manifests with four charts and centralized Airflow and Trino settings.
- Added optional EKS add-on management, local rendering checks and a [deployment runbook](infra/README.md). AWS validation remains pending.

## Display name

- Corrected Payment Stream Flow in the console, API title, screenshots and documentation.

## Monorepo organization

- Separated the payment contract from Kafka delivery and extracted Spark setup and shared SQL rules from the stream.
- Grouped deployment files by technology and moved workstation commands to scripts. Terraform now uses `infra/terraform/`.

## Local tooling

- Added setup, diagnostics and offline tests with a checksum-verified Iceberg runtime.
- Pinned Python 3.11 and the Terraform AWS provider. Added a separate infrastructure check using mocks.

## Phase 3 · Control plane

- Added silver asset detection, retry-safe gold publication and independent maintenance schedules.
- Connected Pushgateway, Prometheus and Grafana. Added local Trino verification against Spark files.
- Built API, Spark and Airflow images. Added EKS manifests, Terraform identities and Helm values.
- Validated locally. AWS deployment, cloud recovery and sustained SLO measurement remain open.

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
