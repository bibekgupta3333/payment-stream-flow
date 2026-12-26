# Local validation before AWS

These observations describe the local sandbox. The original warehouse already held two settled demo payments. No production data, cloud deployment or AWS credentials were used.

| Check | Observed result |
| --- | --- |
| Clean archive | 21 pytest checks passed with the Spark runtime enabled. Ruff and Compose configuration checks passed. |
| Replay | Two invocations with the same saved run ID produced byte-identical 100-row output. A separate fresh replay sent 100 rows to Kafka. |
| Query consistency | After replay Spark and Trino 484 both reported 96 settled, six declined and 1,212,502 settlement cents. Totals survived compaction. |
| Corrections | The live test read 14,428 cents via Trino, then zero after decline, then no row after a delete followed by a stale change. |
| Recovery | The isolated Spark test interrupted processing after bronze. Replaying repaired silver without duplicate source coordinates. Repeating the drill passed. A lost metrics push retried without creating a second gold snapshot. |
| Airflow 3.1.7 | All five DAGs ran locally. A separate scheduler run recorded a scheduled detector and a successful asset-triggered publisher. An unchanged snapshot skipped the detector outlet. Orphan cleanup ran in inspection mode. |
| Observability | Pushgateway, Prometheus and the console reported a 20.25-second p95 for one publication of 100 changed active rows. The seven-panel dashboard loaded. Promtool validated all four alert rules. |
| UI | Checked submission and filtering with scripting disabled and tested layout widths from 160 to 1280 pixels. See [desktop](screenshots/console-1280.png) and [mobile](screenshots/console-390.png). |
| Packaging | Built all three Docker targets on arm64. Verified API import, Airflow DAG discovery, Spark 4.0.1, connector class loading and Iceberg 1.10.1 table creation. The Trino Glue catalog started with networking disabled. |
| Infrastructure | 29 pytest checks passed including six Helm cases. All four project charts passed strict lint and rendered from packaged archives. Both upstream charts rendered. Four mocked Terraform tests, Compose configuration and Spark argument checks passed. |

The local Trino test refreshes a JDBC metadata pointer before each query. It reads the actual Spark files. It does not measure Glue propagation time. The single p95 sample cannot establish sustained freshness or AWS performance.

## Before enabling traffic

Use the [deployment runbook](../infra/README.md). Verify target architecture, private networking, external PostgreSQL, MSK ACLs, IRSA restrictions and secrets. Review the Terraform plan in the intended AWS account. Repeat the correction and deletion checks through Glue and Trino. Test a Spot executor interruption, inspect YuniKorn queues and save redacted timing and cost evidence. Keep expired-file deletion paused until operators confirm recovery requirements.
