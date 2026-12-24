# Paymnet Stream Flow

**Phase 1 · Design only.** This repository describes a small Python payment lakehouse. There is no runnable application, deployment or measured performance result yet.

The demo will replay synthetic payments, correct one payment, delete it, then deliver an old update. The operator should see a producer receipt immediately, observe a separate gold publication, and verify through Trino that the deleted payment stays deleted after restart.

## Read the plan

| Question | Guide |
| --- | --- |
| What ships in each PR? | [Three-phase WBS](WBS.md) |
| Where do events and control signals travel? | [Architecture](docs/architecture.md) and [system behavior](docs/system.md) |
| Which data can we use? | [Hugging Face replay](docs/dataset.md) and [Kafka contract](docs/kafka.md) |
| What persists across restarts? | [Iceberg tables and quality rules](docs/database.md) |
| What does the operator see? | [Desktop and mobile wireframes](docs/wireframe.md) |
| How do we build and deploy it? | [Python conventions](docs/engineering.md) and [Docker, Terraform and EKS](docs/infrastructure.md) |
| How do we detect delays and maintain tables? | [Airflow, Prometheus and Grafana](docs/operations.md) |
| Why these choices? | [Decision record](docs/ADR-001.md) and [project memory](MEMORY.md) |

Use the [contributor guide](AGENTS.md) for review criteria and the [changelog](CHANGELOG.md) for delivered work.
