# Work breakdown structure

One PR per phase. Each numbered item is a proposed commit-sized unit. Phase 1 delivers the plan. The local phase has passed its acceptance checks. Control-plane code is tested locally. AWS acceptance is pending. Keep the demo to one topic, three tables, a single operator page and one SQL reader.

## EKS release preparation

- [x] Verify a 2-vCPU Spot pool and small per-job executor requests for the personal demo.

- [x] Split API, stream, monitoring and Spot capacity into independently tested Helm releases.
- [x] Verify pinned Airflow and Trino templates and mock optional EKS add-ons separately.
- [ ] Confirm cluster ownership, compatible builds, IRSA and a single stream driver during sandbox deployment.

## Console identity

- [x] Align the dashboard, API and documentation on Payment Stream Flow.

## Repository organization

- [x] Separate shared payment delivery, Spark configuration and table rules from job entry points.
- [x] Group deployment assets by technology. Verify Make targets, Docker entry points and Airflow discovery locally.

## Tooling before deployment

- [x] Pin Python and the Terraform AWS provider. Verify the Spark test runtime independently of the local Ivy cache.
- [x] Separate offline regression tests from workstation diagnostics and mock infrastructure checks.
- [ ] Verify AWS access and live resources during the deployment phase.

## Delivery sequence

The chart uses illustrative project days starting at 001. Durations show the order of work and are not delivery commitments. Each phase ends with a PR review.

```mermaid
gantt
    title Three-phase delivery by project day
    dateFormat YYYY-MM-DD
    axisFormat %j
    tickInterval 1day
    section Design
    Contracts and review  :done, design, 2026-01-01, 1d
    section Local
    Python and Kafka      :done, feed, after design, 2d
    Spark and recovery    :done, lake, after feed, 2d
    Local demo review     :done, demo, after lake, 1d
    section EKS
    Platform and Trino    :infra, after demo, 2d
    Airflow and metrics   :ops, after infra, 2d
    Recovery and review   :review, after ops, 1d
```

## Phase 1 · Design and review

**PR 1 · docs/python-plan**

- [x] 1.1 Select the [synthetic source](docs/dataset.md), define change images and specify the expected outcome after a delete and replay.
- [x] 1.2 Document Python architecture, data ownership, checkpoint recovery and the decision to qualify Trino against Iceberg v3.
- [x] 1.3 Design the receipt console, asset scheduling, maintenance safety checks and EKS deployment boundaries.
- [x] 1.4 Define acceptance evidence, review criteria and the handoff to local development.

**Exit check** — Follow one payment from the dataset to the SQL reader. Verify links and consistent field names. Confirm all changes are Markdown and no infrastructure or measured SLO is claimed.

## Phase 2 · Local vertical slice

**Branch · feature/local-payments** depends on the phase 1 contracts. No AWS credentials required.

Start with the [monorepo guide](docs/engineering.md). The [desktop](docs/screenshots/console-1280.png) and [mobile](docs/screenshots/console-390.png) captures show local preview mode.

- [x] Verify the FastAPI preview, map 100 pinned synthetic rows and send demo changes to Docker Kafka.
- [x] Run Spark against Kafka twice using the same checkpoint. Both gold summaries contained two settled payments totaling 28,856 cents.
- [x] Test duplicate ingestion, correction, invalid input, deletion and stale replay in a temporary Iceberg warehouse.
- [x] Add the operator page, same-time conflict reporting and a reproducible interrupted-write drill. Verify the full phase against the table below.

| ID | Planned commit | Acceptance evidence |
| --- | --- | --- |
| 2.1 | Package the Python domain model and pinned replay reader | Offline fixtures pass. A reproducible run maps 100 valid rows without card fields. |
| 2.2 | Add Docker Kafka, producer and FastAPI receipt console | Broker acknowledgement appears in the log. A timeout shows uncertainty. Mobile and desktop captures match the wireframe. |
| 2.3 | Stream into bronze and silver with PySpark 4 | Irregular fields survive in VARIANT. Invalid records stay in bronze. A restart between commits repairs silver. |
| 2.4 | Publish typed gold with quality gates | A failed check leaves the prior snapshot readable. Duplicate, decline, delete and stale replay yield expected totals. |
| 2.5 | Document a repeatable local demo | A clean checkout completes one replay and restart with persistent checkpoints. Attach the commands, test results and snapshot counts. |

**Exit check** — The [recovery drill](docs/kafka.md) passed twice in independent Spark warehouses. Compare business results, record exact dependency versions and verify no credentials or downloaded dataset entered Git.

## Phase 3 · EKS control plane

**Branch · feature/eks-control-plane** depends on phase 2.

- [x] Build three local images and validate Terraform with a mock provider.
- [x] Compare Spark and Trino results after corrections, deletes and compaction.
- [x] Run the scheduler, verify asset-triggered gold and exercise all maintenance DAGs.
- [x] Verify Prometheus scrapes, Grafana provisioning and console status boundaries.
- [ ] Validate cloud access, Spot recovery, sustained freshness and teardown on AWS.

See the [validation record](docs/validation.md) and [deployment checklist](infra/README.md). Before deployment, confirm the target sandbox, shared resources, cost limit and teardown owner. If unavailable, report cloud validation pending.

| ID | Planned commit | Acceptance evidence |
| --- | --- | --- |
| 3.1 | Package images and Terraform for S3, Glue and IRSA | Reviewed plan excludes shared cluster destruction. Verify service account access and checkpoint isolation. |
| 3.2 | Deploy MSK ingestion and qualify Trino | Spark and Trino agree on gold totals after correction, deletion and compaction. Capture the engine versions. |
| 3.3 | Activate Airflow silver asset and gold quality gate | Unchanged snapshots trigger no new publication. A change during a running job is eventually consumed. |
| 3.4 | Add maintenance DAGs and scheduling controls | Inspect orphan dry run, snapshot retention and queue allocations. Replace a Spot executor without duplicate state. |
| 3.5 | Connect Prometheus and Grafana | Demonstrate healthy, delayed, stale and unavailable readings. Record p95, sample count, observation period and visibility lag. |
| 3.6 | Rehearse recovery and teardown | Save redacted evidence, stop producers, remove sandbox resources and confirm remaining costs. |

**Exit check** — Follow the [operations runbook](docs/operations.md). Publish measured results even if the target is missed. Reserve any claim of operating a sub-hour lakehouse for a verified run.

## PR judging rubric

Score each applicable category 0 for missing, 1 for partial and 2 for demonstrated. Review scope, correctness, replay safety, data protection and verification evidence. For phase 1 judge the documented scenarios and checks. For later phases require test results. Record the rationale in the PR. Merge only when each applicable category scores 2 and required repository checks pass.
