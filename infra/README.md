# Deploy Payment Stream Flow on EKS

Run commands from the repository root. Start with local validation. The remaining steps target an approved sandbox and can incur charges. See the [deployment checklist](../docs/infrastructure.md).

| Directory | Owner and purpose |
| --- | --- |
| [addons/eks](addons/eks/) | Cluster operator, optional EKS add-ons in separate Terraform state |
| [addons/karpenter](addons/karpenter/) and [addons/yunikorn](addons/yunikorn/) | Spot NodePool chart and scheduler policy for existing controllers |
| [terraform](terraform/) | Project bucket, Glue database and eight IRSA service accounts |
| [charts](charts/) | Private API and Spark RBAC, monitoring, separate stream Job |
| [helm-values](helm-values/) | Settings for upstream Airflow and Trino charts |
| [spark](spark/) and [trino](trino/) | Spark submission and Trino catalogs |

Compose reads the chart's monitoring files through the `monitoring` symlink.

## 1. Validate locally

Use Helm 4, Docker, Terraform 1.7+, uv, envsubst and shasum. Run `make setup` first.

```sh
make check-helm     # Strict lint and rendered resource tests
make check-infra    # Includes check-helm, Compose, Spark arguments and mock Terraform tests
make check-upstream # Download, verify and render pinned Airflow and Trino archives
```

The checks use example settings. Never apply the generated YAML in `.local/helm`.

## 2. Check cluster ownership

Use an existing standard EKS cluster with IAM OIDC, managed on-demand nodes, Karpenter v1, YuniKorn, PostgreSQL and private MSK. Export `AWS_REGION` and `TF_VAR_cluster_name`.

```sh
aws sts get-caller-identity
kubectl config current-context
aws eks list-addons --cluster-name "$TF_VAR_cluster_name"
kubectl -n kube-system get deployments,daemonsets
helm list -A
version=$(aws eks describe-cluster --name "$TF_VAR_cluster_name" --query cluster.version --output text)
aws eks describe-addon-versions --addon-name metrics-server --kubernetes-version "$version"
```

Leave existing components with their owners. The [EKS add-on](https://docs.aws.amazon.com/eks/latest/userguide/eks-add-ons.html) root defaults to an empty selection. It supports VPC CNI, CoreDNS, kube-proxy and [Metrics Server](https://docs.aws.amazon.com/eks/latest/userguide/community-addons.html). Metrics Server supplies resource metrics. Prometheus collects payment freshness.

For cluster operators only, configure a dedicated encrypted, locked backend and adapt [the example](addons/eks/terraform.tfvars.example) in a private terraform.tfvars. Pin compatible builds. Check for self-managed installations before adding anything. For an agreed transfer of an existing EKS add-on, match its version, configuration and IAM role first. Import each selected existing resource before planning.

```sh
terraform -chdir=infra/addons/eks init
# Only for an existing managed CoreDNS selected for transfer
# terraform -chdir=infra/addons/eks import 'aws_eks_addon.managed["coredns"]' "$TF_VAR_cluster_name:coredns"
terraform -chdir=infra/addons/eks plan
```

Review and apply approved changes separately. Verify selected add-ons are ACTIVE before continuing. Preserve shared add-ons during project cleanup.

## 3. Build images

From the repository root, build with the target node architecture. The example Spot pool is amd64. Use multi-architecture images if on-demand drivers run on another architecture. The local checks used native arm64. These commands build locally and do not push.

```sh
for target in api spark airflow; do
  docker build --platform linux/amd64 --target "$target" -t "payments-${target}:candidate" .
done
```

Keep the chosen image versions immutable once published.

## 4. Prepare the sandbox

1. Set `AWS_REGION`, `TF_VAR_cluster_name` and `TF_VAR_bucket_name`. Verify that the Glue database name `payments` is free. Initialize the project root with `terraform -chdir=infra/terraform init` using its own secure backend, confirm any existing state and review `terraform -chdir=infra/terraform plan` before provisioning. Terraform manages the bucket, Glue database and IRSA roles. Existing EKS and OIDC resources are data sources.
2. Publish the three application images. Export `API_IMAGE`, `SPARK_IMAGE`, `AIRFLOW_REPOSITORY` and `AIRFLOW_TAG`. The Airflow and Spark images must include `/opt/payments/infra/submit.sh`, `spark-defaults.conf` beside it and Spark 4.0.1 under `/opt/spark`.
3. Create namespace `payments` before adding secrets. Create topic `payments`. Set `MSK_BROKERS` to the private SASL/SCRAM bootstrap endpoints. Associate two Secrets Manager users with MSK. Grant the producer topic write and idempotent write, and the consumer topic read and consumer group access. Use TLS and SCRAM-SHA-512. Sync credentials into namespace `payments` as Secrets `msk-producer` and `msk-consumer`, each with keys `KAFKA_USERNAME` and `KAFKA_PASSWORD`.
4. Merge [queues.yaml](addons/yunikorn/queues.yaml) into YuniKorn's scheduler policy with submission ACLs for trusted workloads. Preserve other queues and placement rules. Verify the `default` EC2NodeClass in [the pool settings](addons/karpenter/values.yaml). Keep the cluster-wide Spot pool separate from shared resources. If Spot is unavailable, executors can remain pending.

Restrict pod creation and DAG edits to trusted operators. Pods can select service accounts in this namespace. Provision an empty Airflow database with encrypted transport. Sync these additional Secrets from a private store. Keep login creation disabled until operator access is configured.

| Secret | Key |
| --- | --- |
| grafana-admin | password |
| airflow-postgres | connection |
| airflow-fernet | fernet-key |
| airflow-api-key | api-secret-key |
| airflow-jwt | jwt-secret |

## 5. Install releases in order

Use one installation per chart. The namespace and names match IRSA, Spark and service discovery. If you previously applied static manifests, inventory overlapping objects and plan a controlled migration first. Never force Helm ownership or start another driver on the same checkpoint.

After provisioning the project Terraform root, verify the node class and controller namespace. Install the dedicated pool once with the cluster operator.

The demo targets one 2-vCPU, 8-GiB Spot node. Streaming and one batch job together request 1 CPU and 3 GiB for their executors. Drivers and platform services use separate capacity. Rebuild both Spark and Airflow images after editing [Spark defaults](spark/spark-defaults.conf). Check Spot availability and pod placement on EKS. If the node is interrupted, both jobs can lose their executors.

```sh
export LAKE_BUCKET="${TF_VAR_bucket_name:?}"
terraform -chdir=infra/terraform output -raw accounts | kubectl apply -f -
helm upgrade --install payments-spot infra/addons/karpenter -n karpenter --set-literal nodeClass=default
helm upgrade --install payments-monitoring infra/charts/monitoring -n payments --wait
helm upgrade --install payments infra/charts/payments -n payments --wait \
  --set-literal image="$API_IMAGE" --set-literal brokers="$MSK_BROKERS"
```

Use the verified archives from step 1. Pass the Glue catalog directly so Trino resolves its own environment variables.

```sh
envsubst < infra/helm-values/airflow.yaml | helm upgrade --install airflow \
  .local/helm/airflow-1.18.0.tgz -n payments -f -
envsubst < infra/helm-values/trino.yaml | helm upgrade --install trino \
  .local/helm/trino-1.45.0.tgz -n payments -f - --set-file catalogs.lake=infra/trino/glue.properties
```

Create a one-slot Airflow pool named `payment_maintenance`. Enable detection and publication before maintenance. Confirm there is no active stream driver before this one-time submission.

```sh
kubectl -n payments get pods -o wide
helm install payments-stream infra/charts/stream -n payments \
  --set-literal image="$SPARK_IMAGE" --set-literal brokers="$MSK_BROKERS" \
  --set-literal region="$AWS_REGION" --set-literal bucket="$LAKE_BUCKET"
kubectl -n payments logs job/payments-stream
```

## 6. Verify and recover

Use `kubectl -n payments port-forward svc/grafana 3000:3000` and `kubectl -n payments port-forward svc/payments-api 8000:8000` in separate terminals. Verify a correction and deletion with [the SQL check](../sql/check_gold.sql) in Spark and Trino 484. [Iceberg v3 support is experimental](https://trino.io/docs/current/connector/iceberg.html). Confirm counts after compaction. Orphan inspection is a dry run.

For stream replacement, pause producers, stop the driver, uninstall the stream release and verify no surviving driver or executors before repeating submission. A completed Job alone cannot prove the driver stopped. Preserve the warehouse and matching S3 checkpoint.

For teardown, pause DAGs and producers, stop Spark and export ephemeral monitoring evidence. Uninstall project releases in reverse order. Drain the dedicated pool with its operator. Review `terraform -chdir=infra/terraform plan -destroy` and retention before removing stored data. A nonempty bucket blocks deletion.
