#!/usr/bin/env bash
set -euo pipefail

queue=root.batch
job=${1:-}
entrypoint=$job
args=("local:///opt/payments/jobs/$job.py")
options=(--name "payments-$job")
case "$job" in
  stream)
    queue=root.streaming
    options+=(
      --conf "spark.kubernetes.driverEnv.PUSHGATEWAY_URL=${PUSHGATEWAY_URL:?}"
      --conf "spark.sql.streaming.checkpointLocation=s3a://${LAKE_BUCKET:?}/checkpoints/payments"
      --conf "spark.kubernetes.driverEnv.KAFKA_BOOTSTRAP_SERVERS=${KAFKA_BOOTSTRAP_SERVERS:?}"
      --conf spark.kubernetes.driverEnv.KAFKA_SECURITY_PROTOCOL=SASL_SSL
      --conf spark.kubernetes.driver.secretKeyRef.KAFKA_USERNAME=msk-consumer:KAFKA_USERNAME
      --conf spark.kubernetes.driver.secretKeyRef.KAFKA_PASSWORD=msk-consumer:KAFKA_PASSWORD
    )
    ;;
  gold)
    options+=(--conf "spark.kubernetes.driverEnv.PUSHGATEWAY_URL=${PUSHGATEWAY_URL:?}")
    if [[ -n "${SILVER_SNAPSHOT_ID:-}" ]]; then
      [[ "$SILVER_SNAPSHOT_ID" =~ ^[0-9]+$ ]] || exit 2
      options+=(--conf "spark.kubernetes.driverEnv.SILVER_SNAPSHOT_ID=$SILVER_SNAPSHOT_ID")
    fi
    ;;
  compact|expire|orphans)
    entrypoint=maintenance
    args=("local:///opt/payments/jobs/maintenance.py" "$job")
    ;;
  *) echo "Usage: $0 stream|gold|compact|expire|orphans" >&2; exit 2 ;;
esac

exec "${SPARK_HOME:-/opt/spark}/bin/spark-submit" \
  --master k8s://https://kubernetes.default.svc:443 --deploy-mode cluster \
  --properties-file "$(dirname "$0")/spark-defaults.conf" \
  --conf "spark.kubernetes.container.image=${SPARK_IMAGE:?}" \
  --conf "spark.kubernetes.authenticate.driver.serviceAccountName=$entrypoint" \
  --conf "spark.kubernetes.authenticate.executor.serviceAccountName=$entrypoint-executor" \
  --conf "spark.kubernetes.driver.label.yunikorn.apache.org/queue=$queue" \
  --conf "spark.kubernetes.executor.label.yunikorn.apache.org/queue=$queue" \
  --conf "spark.sql.catalog.lake.warehouse=s3://${LAKE_BUCKET:?}/warehouse" \
  --conf "spark.kubernetes.driverEnv.LAKE_BUCKET=$LAKE_BUCKET" \
  --conf "spark.kubernetes.driverEnv.AWS_REGION=${AWS_REGION:?}" \
  --conf "spark.executorEnv.AWS_REGION=$AWS_REGION" \
  --conf "spark.hadoop.fs.s3a.endpoint.region=$AWS_REGION" \
  "${options[@]}" "${args[@]}"
