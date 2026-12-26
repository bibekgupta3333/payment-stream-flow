SHELL := /bin/bash
PYTHON := .venv/bin/python
SOURCES := apps shared jobs dags tests scripts/iceberg_jar.py
export SPARK_LOCAL_IP := 127.0.0.1
export CHECKPOINT_DISABLE := 1

.PHONY: setup doctor check check-helm check-upstream check-infra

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

check-helm:
	helm lint --strict -n payments infra/charts/payments infra/charts/stream \
		--set image=example.invalid/demo:test --set brokers=example:9096 \
		--set region=us-east-1 --set bucket=example-bucket
	helm lint --strict -n payments infra/charts/monitoring infra/addons/karpenter
	$(PYTHON) -m pytest -q tests/test_charts.py

check-upstream:
	scripts/check-upstream.sh

check-infra: check-helm
	docker compose --profile monitor --profile sql config -q
	scripts/check-submit.sh
	@set -e; for root in infra/terraform infra/addons/eks; do \
		terraform -chdir=$$root fmt -check; \
		terraform -chdir=$$root init -backend=false -input=false -lockfile=readonly; \
		terraform -chdir=$$root validate; \
		terraform -chdir=$$root test; \
	done
