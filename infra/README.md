# EKS examples

These fragments assume existing EKS, private MSK, Karpenter v1 and YuniKorn. Follow the [deployment checklist](../docs/infrastructure.md) before provisioning.

1. Check storage with `terraform fmt -check`, `terraform init -backend=false` and `terraform validate` here. Supply a new bucket name and verify the Glue database name is free before planning.
2. Create namespace `payments`, IRSA trust and permissions for `payments:stream`, and namespace-scoped Spark RBAC. Render `eks.yaml` with `envsubst` and `STREAM_ROLE_ARN`. Verify the EC2NodeClass name. Merge `queues.yaml` into the scheduler policy with submission ACLs.
3. Render `spark-defaults.conf` with `envsubst` using `MSK_BROKERS` and `LAKE_BUCKET`. Use a stable query name and a single writer per checkpoint. Supply the Spark image, dependencies, Kubernetes master, TLS client authentication and Kafka options separately. Use distinct batch identities and `root.batch` for gold and maintenance.
4. Mount `lake.properties` unchanged under Trino's catalog directory with a read-only IRSA identity and `AWS_REGION`. Verify Iceberg v3 reads against Spark before relying on Trino.

## Monitoring example

Use `monitoring/prometheus.yml` with a Pushgateway reachable at `pushgateway:9091`. Set Prometheus as Grafana's default data source and import `monitoring/grafana.json`. The one-hour line is a target. The local gold job does not publish metrics yet, so expect no p95 series until the [measurement plan](../docs/operations.md) is implemented.

The Python jobs currently force a local Hadoop catalog. Before using these templates, replace the local Spark builder with the cluster session, take checkpoint paths from deployment configuration and configure authenticated MSK access. Do not use the local plaintext defaults on EKS.
