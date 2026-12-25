SHELL := /bin/bash
PYTHON := .venv/bin/python
SOURCES := apps shared jobs dags tests scripts/iceberg_jar.py
export SPARK_LOCAL_IP := 127.0.0.1
export CHECKPOINT_DISABLE := 1

.PHONY: setup doctor check check-infra

setup:
	uv sync --locked --all-extras
	$(PYTHON) scripts/iceberg_jar.py --install

doctor:
	bash scripts/doctor.sh

# No dependency resolution, Docker, AWS credentials or broker required.
unexport KAFKA_BOOTSTRAP_SERVERS PUSHGATEWAY_URL PROMETHEUS_URL
check:
	@test -x $(PYTHON) || { echo "Run make setup first"; exit 1; }
	$(PYTHON) -c 'import jinja2, pyspark, pyarrow, huggingface_hub' || { echo "Run make setup to restore dependencies"; exit 1; }
	.venv/bin/ruff check $(SOURCES)
	.venv/bin/ruff format --check $(SOURCES)
	@jar=$$($(PYTHON) scripts/iceberg_jar.py) && ICEBERG_JAR="$$jar" $(PYTHON) -m pytest -q

check-infra:
	docker compose --profile monitor --profile sql config -q
	kubectl kustomize infra/monitoring >/dev/null
	scripts/check-submit.sh
	terraform -chdir=infra/terraform fmt -check
	terraform -chdir=infra/terraform init -backend=false -input=false -lockfile=readonly
	terraform -chdir=infra/terraform validate
	terraform -chdir=infra/terraform test
