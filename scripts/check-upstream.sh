#!/usr/bin/env bash
# Render vendor charts locally. Never use the developer's global Helm repository list.
set -euo pipefail
cd "$(dirname "$0")/.."
cache="$PWD/.local/helm"
mkdir -p "$cache"
export HELM_REPOSITORY_CONFIG="$cache/repositories.yaml" HELM_REPOSITORY_CACHE="$cache/cache"
fetch() {
  local name=$1 version=$2 repo=$3 digest=$4 file
  file="$cache/$name-$version.tgz"
  if [[ ! -f "$file" ]]; then
    helm pull "$name" --repo "$repo" --version "$version" --destination "$cache"
  fi
  echo "$digest  $file" | shasum -a 256 -c -
}
fetch airflow 1.18.0 https://airflow.apache.org 8286a11351af1b874a08395e7bfa73f32d9694977e24496b516b4c2561e0a622
fetch trino 1.45.0 https://trinodb.github.io/charts 44d918d371fd68bded77725cf9bb1f85e6dec595d36ac156a1f42b135641f830

export AWS_REGION=us-east-1 LAKE_BUCKET=example-bucket SPARK_IMAGE=example.invalid/spark:test
export AIRFLOW_REPOSITORY=example.invalid/airflow AIRFLOW_TAG=test
envsubst < infra/helm-values/airflow.yaml | helm template airflow "$cache/airflow-1.18.0.tgz" \
  -n payments -f - > "$cache/airflow.yaml"
envsubst < infra/helm-values/trino.yaml | helm template trino "$cache/trino-1.45.0.tgz" \
  -n payments -f - --set-file catalogs.lake=infra/trino/glue.properties > "$cache/trino.yaml"
grep -q 'example.invalid/airflow:test' "$cache/airflow.yaml"
grep -q 'iceberg.catalog.type=glue' "$cache/trino.yaml"
echo "Upstream manifests rendered under $cache"
