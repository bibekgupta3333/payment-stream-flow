# EKS control plane

Use an isolated sandbox with existing EKS, IAM OIDC, a managed on-demand node group, Karpenter v1, YuniKorn, PostgreSQL and private MSK. This runbook starts in `infra/`. Cloud execution and costs require separate approval. Follow the [deployment checklist](../docs/infrastructure.md).

## Infrastructure map

| Directory | Contents |
| --- | --- |
| `terraform/` | S3, Glue, IRSA, provider lock and mock policy tests |
| `kubernetes/` | Workloads, Karpenter, YuniKorn and Airflow Helm values |
| `spark/` | Submission script and Spark defaults copied into the Spark and Airflow images |
| `trino/` | Local JDBC and AWS Glue catalogs plus Trino Helm values |
| `monitoring/` | Kustomize, Grafana dashboards, Prometheus config and alerts |

Local helpers live in [scripts](../scripts/). The original local Airflow, Trino and submission check paths remain available as links. Terraform now runs from `infra/terraform/`. If an older checkout already manages resources, confirm its state and backend before running any plan from the new path.

## Local checks

Use Terraform 1.7+ with the AWS provider. The test uses a mock provider and verifies the eight IRSA service accounts and stream-only checkpoint permission.

```sh
terraform -chdir=terraform fmt -check
terraform -chdir=terraform init -backend=false -lockfile=readonly
terraform -chdir=terraform validate
terraform -chdir=terraform test
../scripts/check-submit.sh
```

The submission check replaces Spark with echo. Verify actual Glue locations, IAM decisions, scheduler placement and recovery in EKS.

## Build for EKS

From the repository root, build with the target node architecture. The example Spot pool is amd64. Use multi-architecture images if on-demand drivers run on another architecture. The local checks used native arm64. These commands build locally and do not push.

```sh
for target in api spark airflow; do
  docker build --platform linux/amd64 --target "$target" -t "payments-${target}:candidate" .
done
kubectl kustomize infra/monitoring
```

Return to `infra/` for the remaining commands. Keep the chosen image versions immutable once published.

## Prepare the sandbox

1. Set `AWS_REGION`, `TF_VAR_cluster_name` and `TF_VAR_bucket_name`. Verify that the Glue database name `payments` is free. Secure Terraform state and review `terraform -chdir=terraform plan` before provisioning. Terraform manages the bucket, Glue database and IRSA roles. Existing EKS and OIDC resources are data sources.
2. Publish the three application images. Export `API_IMAGE`, `SPARK_IMAGE`, `AIRFLOW_REPOSITORY` and `AIRFLOW_TAG`. The Airflow and Spark images must include `/opt/payments/infra/submit.sh`, `spark-defaults.conf` beside it and Spark 4.0.1 under `/opt/spark`.
3. Create topic `payments`. Set `MSK_BROKERS` to the private SASL/SCRAM bootstrap endpoints. Associate two Secrets Manager users with MSK. Grant the producer topic write and idempotent write, and the consumer topic read and consumer group access. Use TLS and SCRAM-SHA-512. Sync credentials into namespace `payments` as Secrets `msk-producer` and `msk-consumer`, each with keys `KAFKA_USERNAME` and `KAFKA_PASSWORD`.
4. Merge [queues.yaml](kubernetes/queues.yaml) into YuniKorn's scheduler policy with submission ACLs for trusted workloads. Preserve other queues and placement rules. Verify the `default` EC2NodeClass in [spot.yaml](kubernetes/spot.yaml). Keep the cluster-wide Spot pool separate from shared resources. If Spot is unavailable, executors can remain pending.

## Start the data plane

After provisioning, check the Kubernetes context and create namespace `payments` before adding secrets or accounts. Restrict pod creation and DAG edits to trusted operators. A pod submitter can select service accounts in this namespace. Drivers have namespace RBAC and executors have only their workload's AWS permissions.

```sh
export LAKE_BUCKET="${TF_VAR_bucket_name:?}"
terraform -chdir=terraform output -raw accounts | kubectl apply -f -
kubectl apply -f kubernetes/spot.yaml
envsubst < kubernetes/eks.yaml | kubectl apply -f -
kubectl -n payments get pods -o wide
kubectl -n payments logs job/payments-stream
```

Create Secret `grafana-admin` with key `password` in namespace `payments`. Deploy with `kubectl apply -k monitoring` before starting jobs. These ephemeral monitoring services expose only ClusterIP endpoints with `pushgateway:9091` and `prometheus:9090`. Preserve captures externally before teardown. Use `kubectl -n payments port-forward svc/grafana 3000:3000` for the dashboard. Verify API access via `kubectl -n payments port-forward svc/payments-api 8000:8000`. A submission client can exit while its driver survives. Check existing drivers before restarting. Only one writer may use the S3 checkpoint.

## Airflow and Trino

Create the following Kubernetes secrets from a private store. Provision an empty Airflow database with encrypted transport. Disable default accounts and configure operator access before exposing either UI.

| Secret | Key |
| --- | --- |
| airflow-postgres | connection |
| airflow-fernet | fernet-key |
| airflow-api-key | api-secret-key |
| airflow-jwt | jwt-secret |

Render the charts first. To deploy in the approved sandbox, replace `helm template` with `helm upgrade --install`. Keep `trino/glue.properties` outside envsubst because Trino resolves its own environment variables.

```sh
envsubst < kubernetes/airflow-values.yaml | helm template airflow airflow \
  --repo https://airflow.apache.org --version 1.18.0 -n payments -f -
envsubst < trino/values.yaml | helm template trino trino \
  --repo https://trinodb.github.io/charts --version 1.45.0 -n payments \
  -f - --set-file catalogs.lake=trino/glue.properties
```

Create a one-slot Airflow pool named `payment_maintenance`. Enable detection and publication before maintenance. Verify a correction and delete via [the SQL check](../sql/check_gold.sql) in Spark and Trino 484. [Iceberg v3 support is experimental](https://trino.io/docs/current/connector/iceberg.html). Confirm the counts after compaction. Orphan inspection is a dry run.

## Stop

Pause DAGs and producers, stop stream submission and check for surviving Spark drivers. Uninstall only the demo releases and remove dedicated workloads. Drain the dedicated Spot pool. Preserve the warehouse and matching checkpoint for recovery. Review `terraform -chdir=terraform plan -destroy` and retention before removing stored data. A nonempty bucket blocks deletion.
