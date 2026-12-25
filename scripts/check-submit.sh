#!/usr/bin/env bash
# Exercise the same argument builder as Airflow, without starting Spark.
set -euo pipefail
cd "$(dirname "$0")/../infra/spark"
export SPARK_HOME
SPARK_HOME=$(mktemp -d)
mkdir "$SPARK_HOME/bin"
ln -s /bin/echo "$SPARK_HOME/bin/spark-submit"
trap 'unlink "$SPARK_HOME/bin/spark-submit"; rmdir "$SPARK_HOME/bin" "$SPARK_HOME"' EXIT
export AWS_REGION=us-east-1 SPARK_IMAGE=demo LAKE_BUCKET=example
export KAFKA_BOOTSTRAP_SERVERS=broker:9096 PUSHGATEWAY_URL=http://pushgateway:9091

for action in stream gold compact expire orphans; do
  command=$(SILVER_SNAPSHOT_ID=42 ./submit.sh "$action")
  queue=batch
  role=maintenance
  case "$action" in
    stream)
      queue=streaming
      role=stream
      [[ "$command" == *"secretKeyRef.KAFKA_PASSWORD=msk-consumer:KAFKA_PASSWORD"* ]]
      [[ "$command" == *"checkpointLocation=s3a://example/checkpoints/payments"* ]]
      [[ "$command" == *"driverEnv.PUSHGATEWAY_URL=http://pushgateway:9091"* ]]
      ;;
    gold)
      role=gold
      [[ "$command" == *"driverEnv.SILVER_SNAPSHOT_ID=42"* ]]
      ;;
    *) [[ "$command" == *"maintenance.py $action" ]] ;;
  esac
  [[ "$command" == *"driver.serviceAccountName=$role "* ]]
  [[ "$command" == *"executor.serviceAccountName=$role-executor "* ]]
  for pod in driver executor; do
    [[ "$command" == *"$pod.label.yunikorn.apache.org/queue=root.$queue"* ]]
  done
done
if ./submit.sh invalid 2>/dev/null; then exit 1; fi
