# Python engineering plan

Target Python 3.11 across local development, PySpark drivers and executors. Verify support in the selected Airflow 3 and Spark 4 images before locking dependencies. Keep Airflow and Spark environments separate. Use the JVM supplied with the tested Spark distribution.

## Monorepo plan

Start with one synthetic change. Accept it locally before adding a broker. Reuse the same JSON for Spark and the same table names for SQL. Keep one file per job and introduce subpackages only when several files share a responsibility.

```text
apps/api.py       FastAPI endpoints and recent receipts
shared/payment.py Payment model and Kafka publisher used by API and replay
jobs/replay.py    Convert synthetic data to payment changes
jobs/stream.py    Read Kafka and write bronze and silver
jobs/gold.py      Check silver and publish gold
dags/             Airflow scheduling example
sql/              Trino verification query
infra/            Example deployment and monitoring settings
tests/            Small offline checks
compose.yaml      Local Kafka
```

Use one root pyproject.toml and uv.lock. Run commands from the repository root. Keep Airflow in its own runtime. Apps and jobs may import shared code. Shared code must never import apps or jobs.

1. Run the HTTP example without credentials. Check that invalid input is rejected.
2. Start Kafka and opt into broker delivery. Confirm a receipt means the broker acknowledged the event.
3. Run Spark with a local warehouse and a separate checkpoint. Test a correction and delete before wiring in scheduling.
4. Read the EKS examples only after the local flow is clear. Real roles, cluster access, networking and cloud validation belong to phase 3.

## Coding style

Aim for roughly 90% object-oriented design and 10% functional helpers by responsibility. Classes own dependencies, state, retries and lifecycle. Pass clients and a clock through constructors. Keep amount parsing, status mapping and percentile calculations pure. Prefer native Spark column expressions to per-row Python callbacks. Avoid classes that only wrap a single calculation.

Use four spaces, type annotations, PascalCase classes and snake_case functions. Define dependencies in pyproject.toml and lock reproducible versions. Keep configuration in environment variables, resolve AWS identity through IRSA and log only operational counts and correlation IDs.

## Future verification

- Format and lint with Ruff. Run mypy on typed application boundaries and pytest on `test_*.py` modules.
- Unit-test malformed fields, decimal rounding rejection, same-time conflicts, late events and freshness boundaries using a fixed clock.
- Run integration tests against disposable Kafka and a durable local Iceberg warehouse. Restart Spark between writes and reconcile all three layers.
- Use a keyboard and narrow viewport to verify the console. Compare gold results across Spark and Trino before the EKS demonstration.

The scaffold demonstrates boundaries. The WBS lists the evidence needed before each phase is complete.
