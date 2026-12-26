# Payment Stream Flow

A small Python monorepo for following synthetic payments from an HTTP request to an Iceberg table. Start with [the file guide](docs/engineering.md). Run the full flow locally without AWS. For deployment preparation, start with the [EKS checklist](infra/README.md) and [local validation record](docs/validation.md).

## Repository map

| Task | Start here |
| --- | --- |
| Change the operator console | [FastAPI routes](apps/api.py), [templates](apps/templates/) and [CSS](apps/static/) |
| Change the payment format or delivery | [Payment contract](shared/payment.py) and [Kafka publisher](shared/publisher.py) |
| Follow a payment through the lake | [Replay](jobs/replay.py) → [stream](jobs/stream.py) → [gold](jobs/gold.py) → [SQL check](sql/check_gold.sql) |
| Change scheduling or retention | [Airflow DAGs](dags/payments.py) and [maintenance](jobs/maintenance.py) |
| Run checks or configure infrastructure | [Tests](tests/), [local scripts](scripts/) and [deployment files](infra/README.md) |

## Set up the tools

Use Make, uv and Java 17. Run these commands at the repository root.

```sh
make setup       # Install locked Python dependencies and verify the Iceberg JAR
make check       # Run Ruff and the full local test suite offline
make doctor      # Inspect local tools, including Docker and the AWS CLI
make check-helm  # Lint and test the four project charts
make check-infra # Include Helm, Compose, Spark arguments and mock Terraform tests
make check-upstream # Verify and render pinned Airflow and Trino charts
```

Setup needs network access on first use. It selects Python 3.11 and stores the verified Spark test runtime under `.local/jars/`. For a pre-downloaded runtime, set `ICEBERG_JAR` to its absolute path before setup. The checksum is checked in both cases.

See [infrastructure prerequisites](infra/README.md) for the Helm, Terraform and upstream checks. Start Docker before running the doctor. The infrastructure check may download the locked Terraform provider. The upstream check caches verified charts locally. These checks leave AWS and Kubernetes untouched. For separate Airflow tooling see the [operations guide](docs/operations.md).

## Try one payment

Run from the repository root with uv and Python 3.11. Leave `KAFKA_BOOTSTRAP_SERVERS` unset for a local preview.

```sh
.venv/bin/uvicorn apps.api:app
```

Open [the operator console](http://127.0.0.1:8000/) to send and filter payments. See the [desktop](docs/screenshots/console-1280.png) and [mobile](docs/screenshots/console-390.png) views. For JSON, open [the API page](http://127.0.0.1:8000/docs) and try `POST /demo`, then `GET /`. The demo generates a settled USD payment for 14,428 cents. A local receipt stays in memory. The API retains 30 receipts and clears them on restart. Use synthetic inputs only.

## Send it through Kafka and Spark

Stop the preview server. Start Docker and install Java 17. The first Spark run downloads the Kafka and Iceberg connectors from Maven.

```sh
docker compose up -d --wait kafka
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic payments --partitions 1 --replication-factor 1
KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092 uv run uvicorn apps.api:app
```

In another terminal at the repository root, send one event and process the available offsets.

```sh
curl -X POST http://127.0.0.1:8000/demo
RUN_ONCE=1 uv run --extra lake python -m jobs.stream
uv run --extra lake python -m jobs.gold
```

Expect `delivery` to be `kafka` and the gold summary to include the settlement. Repeat the two job commands without sending another payment. The count should stay the same. Omit `RUN_ONCE` for continuous ingestion. Keep the named Kafka volume, `.local/warehouse` and `.local/checkpoints` together across restarts. Stop the server with Ctrl+C and run `docker compose stop kafka`.

## Check the full flow locally

From the repository root, with Docker and Java 17 available, run the commands below. Use the same working directory for Spark and Compose. The Trino container mounts the local warehouse read-only at its original absolute path.

```sh
uv sync --locked --all-extras
docker compose --profile monitor --profile sql up -d --wait
docker compose exec kafka /opt/kafka/bin/kafka-topics.sh --bootstrap-server 127.0.0.1:9092 --create --if-not-exists --topic payments --partitions 1 --replication-factor 1
.venv/bin/python -m tests.local_flow
```

This test sends a payment through FastAPI and Kafka, processes it with Spark, then queries Trino. It repeats after a decline, a delete and a stale replay. Expect settlement of 14,428 cents, then zero, then no row. To inspect gold again run `scripts/check-trino.sh`. The script refreshes a temporary PostgreSQL catalog pointer. AWS uses Glue instead.

To run the [dataset replay](docs/dataset.md) and see current metrics, export the following variables in the shell running the jobs and API.

```sh
export KAFKA_BOOTSTRAP_SERVERS=127.0.0.1:9092
export PUSHGATEWAY_URL=http://127.0.0.1:9091
export PROMETHEUS_URL=http://127.0.0.1:9090
export GRAFANA_URL=http://127.0.0.1:3000/d/payment-freshness
.venv/bin/python -m jobs.replay --run demo1
RUN_ONCE=1 .venv/bin/python -m jobs.stream
.venv/bin/python -m jobs.gold
.venv/bin/uvicorn apps.api:app
```

Reusing `demo1` resends the same 100 changes from `.local/replays`. Choose a fresh ID for a latency measurement. Open the [console](http://127.0.0.1:8000/) or [Grafana](http://127.0.0.1:3000/d/payment-freshness) after one 15-second scrape. The console lists receipts from this API process. CLI replay affects the lake directly.

## Airflow and tests

For automatic gold publication, follow the [Airflow instructions](docs/operations.md) instead of manually invoking the gold job. Keep one writer per table. Stop the demo containers with `docker compose --profile monitor --profile sql stop`.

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
