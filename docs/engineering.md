# Python engineering guide

Target Python 3.11 across local development, PySpark drivers and executors. Verify support in the selected Airflow 3 and Spark 4 images before locking dependencies. Keep Airflow and Spark environments separate. Use the JVM supplied with the tested Spark distribution.

## Monorepo layout

Use one root `pyproject.toml` and `uv.lock`. Run commands from the repository root unless a runbook specifies a working directory.

- `apps/` serves HTTP requests, reads Prometheus and renders the console. Keep templates and styles beside the API.
- `shared/payment.py` defines the wire contract. Both the API and replay job use `shared/publisher.py` for delivery. The contract has no Kafka dependency.
- `jobs/` contains four entry points. Run `python -m jobs.replay`, `jobs.stream`, `jobs.gold` or `jobs.maintenance` in the project environment. Keep Spark configuration in `jobs/spark.py` and common column and validation expressions in `jobs/schema.py`. Jobs should not import another job to start Spark.
- `dags/` declares Airflow schedules. `shared/control.py` reads snapshot metadata and submits jobs. Keep Spark imports out of DAG parsing.
- `sql/` contains the gold reconciliation query and local catalog setup. `tests/` separates pytest checks from the opt-in live flow.
- `scripts/` holds workstation tools. `infra/` groups deployment files by technology. See the [infrastructure map](../infra/README.md).

## Coding style

Aim for roughly 90% object-oriented design and 10% functional helpers by responsibility. Classes own dependencies, state, retries and lifecycle. Pass clients and a clock through constructors. Keep amount parsing, status mapping and percentile calculations pure. Prefer native Spark column expressions to per-row Python callbacks. Avoid classes that only wrap a single calculation.

Use four spaces, type annotations, PascalCase classes and snake_case functions. Define dependencies in pyproject.toml and lock reproducible versions. Keep configuration in environment variables, resolve AWS identity through IRSA and log only operational counts and correlation IDs.

## Verification

- Format and lint with Ruff. Run pytest on `test_*.py` modules.
- Unit-test malformed fields, decimal rounding rejection, same-time conflicts, late events and freshness boundaries using a fixed clock.
- Run integration tests against disposable Kafka and a durable local Iceberg warehouse. Restart Spark between writes and reconcile all three layers.
- Use a keyboard and narrow viewport to verify the console. Compare gold results across Spark and Trino before the EKS demonstration.

The WBS lists the evidence needed before each phase is complete.
