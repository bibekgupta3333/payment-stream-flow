# Infrastructure deployment checklist

This is a proposed sandbox deployment. It assumes a shared EKS cluster, private MSK brokers and synthetic payments. The planned application uses Python with FastAPI and PySpark.

## Prepare the sandbox

- [ ] Verify the AWS account, region and Kubernetes context. Identify the existing EKS OIDC provider, on-demand node group, Karpenter node class and YuniKorn scheduler. Record which resources belong to the shared cluster.
- [ ] Build separate Docker images for FastAPI and the PySpark driver and executors. Pin Spark 4, the matching Scala and Iceberg runtime, the Kafka connector and AWS dependencies. Run tests, scan images and publish immutable digests to ECR.
- [ ] Follow the [Helm runbook](../infra/README.md). Record add-on ownership, check builds against the cluster version and isolate shared add-on state from project teardown.
- [ ] Use Terraform to provision a private, encrypted S3 bucket with separate warehouse and checkpoint prefixes, the Glue database `payments` and IAM roles. Protect remote state with encryption and locking. Run `terraform fmt -check`, `terraform init`, `terraform validate` and `terraform plan`. Review replacements, access scope and costs before applying.

## Separate workload identities

Create a dedicated Kubernetes namespace. Bind each IAM role through IRSA to one service account using the exact OIDC subject and STS audience. Block pod access to node credentials.

| Workload | Required access |
| --- | --- |
| FastAPI | Publish to the payments topic and read a fixed Prometheus summary. No S3 or Glue access. |
| Stream | Consume payments with a dedicated group. Update bronze, silver and the stream checkpoint. |
| Airflow 3 | Read the Glue silver pointer and its S3 metadata files and submit approved jobs in the namespace. Keep scheduler and task permissions separate. |
| Gold | Read silver and write gold, including Glue metadata updates. |
| Maintenance | Rewrite files and delete expired objects only under the managed table prefixes. Exclude checkpoints. |
| Trino | Read Glue metadata and warehouse files. Set the Iceberg catalog to read-only. |

Use TLS with MSK client authentication and topic-level authorization. Restrict network paths to required brokers and endpoints. Keep credentials out of images, DAGs and Terraform variables.

## Deploy and verify

```mermaid
flowchart LR
    TF[Terraform] -.->|Provisions| IAM[IAM roles]
    TF -.-> GL[Glue catalog]
    TF -.-> S3[S3 lake and checkpoints]
    subgraph EKS[EKS]
        API[FastAPI]
        AF[Airflow 3] -->|Batch jobs| Y[YuniKorn queues]
        ST[Streaming job] --> Y
        Y --> D[On-demand drivers]
        D --> EX[Spot executors]
        KP[Karpenter] -.->|Provides capacity| EX
        TR[Trino]
        SA[Service accounts]
    end
    SA -.->|IRSA| IAM
    API -->|TLS| K[Private MSK]
    K --> EX
    D --> GL
    EX --> S3
    TR --> GL
    TR --> S3
    AF -->|Poll| GL
```

1. Deploy FastAPI behind a private service. Publish a synthetic update keyed by payment ID.
2. Start a single PySpark stream per checkpoint. Place drivers on on-demand nodes and executors on a capped Karpenter Spot pool. Reserve capacity for the YuniKorn streaming queue and cap the batch queue. Replace one executor and confirm checkpoint recovery without duplicate payments.
3. Deploy Airflow 3 on EKS. Detect a changed Glue silver metadata pointer, emit a silver asset update and run quality checks before publishing gold. Schedule compaction, expiry and orphan inspection independently. Require review before orphan deletion.
4. Point Trino at the same Glue catalog and S3 warehouse. [Trino 484 treats Iceberg v3 as experimental](https://trino.io/docs/current/connector/iceberg.html). Compare Spark and Trino counts and settlement totals after updates and deletes. Check Grafana for fresh Prometheus samples and p95 event-to-gold latency below 3,600 seconds.

## Tear down

Pause publishers and DAGs. Stop drivers and verify that executors exited. Preserve checkpoints and retained snapshots together for recovery. Remove project workloads and review `terraform plan -destroy` for shared resources before approved cleanup. Confirm project Spot nodes have drained and check for remaining storage charges.
