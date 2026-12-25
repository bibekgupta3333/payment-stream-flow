#!/usr/bin/env bash
# Use an isolated Airflow install so its dependency pins never replace PySpark's.
set -euo pipefail
cd "$(dirname "$0")/.."
export AIRFLOW_HOME="${PAYMENTS_AIRFLOW_HOME:-$PWD/.local/airflow-local}"
export AIRFLOW__CORE__LOAD_EXAMPLES=False AIRFLOW__CORE__DAGS_FOLDER="$PWD/dags"
export PYTHONPATH="$PWD" PAYMENT_PYTHON="$PWD/.venv/bin/python"
export WAREHOUSE="$PWD/.local/warehouse" LAKE_MODE=local SPARK_LOCAL_IP=127.0.0.1
export PATH="$PWD/.local/airflow-env/bin:$PATH"
if [[ ${1:-} == setup ]]; then
  mkdir -p .local
  curl -fsSL https://raw.githubusercontent.com/apache/airflow/constraints-3.1.7/constraints-3.11.txt -o .local/constraints.txt
  if [[ ! -x .local/airflow-env/bin/python ]]; then
    uv venv --python 3.11 .local/airflow-env
  fi
  uv pip install --python .local/airflow-env/bin/python -c .local/constraints.txt apache-airflow==3.1.7 boto3
  airflow db migrate
  airflow pools set payment_maintenance 1 'One maintenance writer'
  exit
fi
if [[ ! -x .local/airflow-env/bin/airflow ]]; then
  echo 'Run scripts/local-airflow.sh setup first.' >&2
  exit 1
fi
exec airflow "$@"
