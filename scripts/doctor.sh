#!/usr/bin/env bash
# Local discovery only. Never query a cluster, AWS account or registry.
set -uo pipefail
failed=0
check() {
  local label=$1 result
  shift
  if result=$("$@" 2>&1); then
    printf 'OK    %-18s %s\n' "$label" "${result%%$'\n'*}"
  else
    printf 'FAIL  %-18s %s\n' "$label" "${result%%$'\n'*}" >&2
    failed=1
  fi
}

check uv uv --version
check python .venv/bin/python -c 'import sys, pyspark; print(sys.version.split()[0], "Spark", pyspark.__version__)'
check iceberg .venv/bin/python scripts/iceberg_jar.py
check java "${JAVA_HOME:+$JAVA_HOME/bin/}java" -version
check docker docker version --format '{{.Server.Version}}'
check compose docker compose version
check buildx docker buildx version
check terraform env CHECKPOINT_DISABLE=1 terraform version
check kubectl kubectl version --client
check helm helm version --short
check envsubst envsubst --version
check aws aws --version
if [[ -x .local/airflow-env/bin/airflow ]]; then
  check airflow .local/airflow-env/bin/python -c 'import importlib.metadata as m; print(m.version("apache-airflow"))'
else
  echo 'INFO  Optional Airflow environment absent. Run scripts/local-airflow.sh setup for DAG tests.'
fi
if ((failed)); then
  echo "For missing Python dependencies or Iceberg, run make setup." >&2
fi
exit "$failed"
