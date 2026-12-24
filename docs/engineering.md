# Python engineering plan

Target Python 3.11 across local development, PySpark drivers and executors. Verify support in the selected Airflow 3 and Spark 4 images before locking dependencies. Keep Airflow and Spark environments separate. Use the JVM supplied with the tested Spark distribution.

## Proposed organization

| Path | Responsibility |
| --- | --- |
| src/payment_stream_flow/api/ | FastAPI controllers, request validation, forms and templates |
| src/payment_stream_flow/domain/ | Immutable PaymentChange, status and operation types |
| src/payment_stream_flow/services/ | ReplayService, ReceiptService and orchestration logic |
| src/payment_stream_flow/adapters/ | Kafka producer, Hugging Face reader and Prometheus client |
| src/payment_stream_flow/jobs/ | BronzeSilverStream, GoldPublisher and maintenance jobs |
| dags/ | Thin Airflow definitions that submit packaged jobs |
| tests/ | Unit, integration, recovery and browser checks with small synthetic fixtures |
| infra/ | Future Docker, Terraform, Kubernetes and dashboard assets |

Use the controller, service and repository boundaries familiar from Spring Boot in Python packages. Keep one Python application and no Java web service.

## Coding style

Aim for roughly 90% object-oriented design and 10% functional helpers by responsibility. Classes own dependencies, state, retries and lifecycle. Pass clients and a clock through constructors. Keep amount parsing, status mapping and percentile calculations pure. Prefer native Spark column expressions to per-row Python callbacks. Avoid classes that only wrap a single calculation.

Use four spaces, type annotations, PascalCase classes and snake_case functions. Define dependencies in pyproject.toml and lock reproducible versions. Keep configuration in environment variables, resolve AWS identity through IRSA and log only operational counts and correlation IDs.

## Future verification

- Format and lint with Ruff. Run mypy on typed application boundaries and pytest on `test_*.py` modules.
- Unit-test malformed fields, decimal rounding rejection, same-time conflicts, late events and freshness boundaries using a fixed clock.
- Run integration tests against disposable Kafka and a durable local Iceberg warehouse. Restart Spark between writes and reconcile all three layers.
- Use a keyboard and narrow viewport to verify the console. Compare gold results across Spark and Trino before the EKS demonstration.

These are planned checks. No dependency manifest, application or test commands are available in phase 1.
