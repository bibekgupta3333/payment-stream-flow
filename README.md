# Paymnet Stream Flow

A small Python monorepo for following synthetic payments from an HTTP request to an Iceberg table. Start with [the file guide](docs/engineering.md). The API and Spark jobs run locally. The [EKS settings](infra/README.md), Airflow DAG and monitoring files are examples.

## Try one payment

Run from the repository root with uv and Python 3.11. Leave `KAFKA_BOOTSTRAP_SERVERS` unset for a local preview.

```sh
uv sync --python 3.11 --locked
uv run pytest -q
uv run uvicorn apps.api:app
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

## More examples

- Preview 100 [Hugging Face payments](docs/dataset.md) with `uv run --extra replay python -m jobs.replay`. Set the same broker variable on that command to send them. Use `--run example1` to persist the same 100 images under `.local/replays` for repeat runs. Omit it for fresh IDs.
- For the optional Spark test, set `ICEBERG_JAR` to the absolute path of the Iceberg Spark 4.0 Scala 2.13 runtime JAR version 1.10.1 and run `uv run --extra lake pytest -q`. Without it the integration test skips.
- [Airflow 3](dags/payments.py) demonstrates an asset schedule. Emit the silver asset manually in an isolated Airflow environment with the repository on PYTHONPATH, the lake dependencies and an absolute WAREHOUSE shared with Spark.
- [SQL](sql/check_gold.sql) compares the same totals in Spark and Trino. Trino requires the shared catalog described in [infrastructure](docs/infrastructure.md).

The [WBS](WBS.md) tracks remaining work including the operator UI, automatic asset detection, maintenance and measured freshness. No cloud deployment is required for these local commands.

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
