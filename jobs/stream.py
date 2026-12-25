import json
import os
import time
from urllib.request import Request, urlopen

from pyspark.sql import DataFrame, SparkSession

from jobs.schema import FIELDS, VALID
from jobs.spark import kafka_options, spark_session


def push_stream(**gauges: float) -> None:
    gateway = os.getenv("PUSHGATEWAY_URL")
    if not gateway:
        return
    body = "".join(f"payment_{name} {value}\n" for name, value in gauges.items())
    # POST replaces only the listed gauges. Lag arrives after the batch commits.
    request = Request(
        gateway.rstrip("/") + "/metrics/job/payment_stream",
        data=body.encode(),
        method="POST",
        headers={"Content-Type": "text/plain; version=0.0.4"},
    )
    try:
        with urlopen(request, timeout=3):
            pass
    except OSError:
        print("Stream metrics unavailable. Check the Pushgateway endpoint.")


def kafka_lag(source: dict) -> int | None:
    try:
        latest = json.loads(source["latestOffset"])["payments"]
        end = json.loads(source["endOffset"])["payments"]
        if latest and latest.keys() == end.keys():
            return sum(max(0, latest[key] - end[key]) for key in latest)
    except (KeyError, ValueError, TypeError, AttributeError):
        pass
    maximum = source.get("metrics", {}).get("maxOffsetsBehindLatest")
    return int(maximum) if maximum is not None else None


class PaymentStream:
    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark
        if os.getenv("LAKE_MODE") != "eks":
            spark.sql("CREATE NAMESPACE IF NOT EXISTS lake.payments")
        # Iceberg 1.10's vectorized Parquet reader cannot replay VARIANT rows.
        spark.sql("""
            CREATE TABLE IF NOT EXISTS lake.payments.bronze (
                topic STRING, partition INT, offset BIGINT, key STRING, raw STRING,
                payload VARIANT, ingested_at TIMESTAMP, validation_error STRING
            ) USING iceberg TBLPROPERTIES (
                'format-version'='3', 'read.parquet.vectorization.enabled'='false'
            )
        """)
        spark.sql(f"""
            CREATE TABLE IF NOT EXISTS lake.payments.silver ({FIELDS}, op STRING)
            USING iceberg TBLPROPERTIES ('format-version'='3')
        """)

    def ingest(self, batch: DataFrame, batch_id: int) -> None:
        if batch.isEmpty():
            return
        # foreachBatch owns a session. Temporary views are visible only there.
        sql = batch.sparkSession.sql
        batch.selectExpr(
            "topic",
            "partition",
            "offset",
            "CAST(key AS STRING) AS key",
            "CAST(value AS STRING) AS raw",
            "try_parse_json(CAST(value AS STRING)) AS payload",
        ).createOrReplaceTempView("incoming")
        classified = sql(f"""
            WITH parsed AS (
                SELECT *,
                    try_variant_get(payload, '$.id', 'string') AS id,
                    try_variant_get(payload, '$.amountCents', 'bigint') AS amount_cents,
                    try_variant_get(payload, '$.currency', 'string') AS currency,
                    try_variant_get(payload, '$.status', 'string') AS status,
                    try_variant_get(payload, '$.eventTime', 'timestamp') AS event_time,
                    try_variant_get(payload, '$.op', 'string') AS op
                FROM incoming
            )
            , images AS (
                SELECT *, IF({VALID} AND key = id
                    AND schema_of_variant(variant_get(payload, '$.id')) = 'STRING'
                    AND schema_of_variant(variant_get(payload, '$.amountCents')) = 'BIGINT'
                    AND try_variant_get(payload, '$.eventTime', 'string')
                        RLIKE '^[0-9]{{4}}-[0-9]{{2}}-[0-9]{{2}}T[0-9]{{2}}:[0-9]{{2}}:[0-9]{{2}}([.][0-9]{{1,6}})?(Z|[+]00:00)$',
                    struct(amount_cents, currency, status, op), NULL) AS image
                FROM parsed
            )
            SELECT i.*, CASE
                WHEN image IS NULL THEN 'invalid image'
                WHEN image <> IF(s.id IS NULL,
                    first(image, true) OVER (
                        PARTITION BY i.id, i.event_time ORDER BY i.partition, i.offset
                    ), struct(s.amount_cents, s.currency, s.status, s.op))
                    THEN 'same-time conflict'
                END AS validation_error
            FROM images i LEFT JOIN lake.payments.silver s
                ON i.id = s.id AND i.event_time = s.event_time
        """).cache()
        classified.createOrReplaceTempView("changes")
        try:
            rejected = classified.where("validation_error IS NOT NULL").count()
            print(f"batch={batch_id} rejected={rejected}")
            self._bronze(batch.sparkSession)
            self._silver(batch.sparkSession)
            push_stream(last_ingest_seconds=time.time(), rejected_rows=rejected)
        finally:
            classified.unpersist()

    def _bronze(self, session: SparkSession) -> None:
        # Both merges must finish before Spark advances the checkpoint.
        session.sql("""
            MERGE INTO lake.payments.bronze b USING changes c
            ON b.topic=c.topic AND b.partition=c.partition AND b.offset=c.offset
            WHEN NOT MATCHED THEN INSERT
                (topic, partition, offset, key, raw, payload, ingested_at, validation_error) VALUES
                (c.topic, c.partition, c.offset, c.key, c.raw, c.payload, current_timestamp(), c.validation_error)
        """)

    def _silver(self, session: SparkSession) -> None:
        session.sql("""
            MERGE INTO lake.payments.silver s USING (
                SELECT id, amount_cents, currency, status, event_time, op FROM (
                    SELECT *, row_number() OVER (PARTITION BY id ORDER BY event_time DESC, offset DESC) AS rn
                    FROM changes WHERE validation_error IS NULL
                ) WHERE rn = 1
            ) c ON s.id = c.id
            WHEN MATCHED AND c.event_time > s.event_time THEN UPDATE SET *
            WHEN NOT MATCHED THEN INSERT *
        """)

    def run(self, brokers: str, checkpoint: str) -> None:
        events = (
            self.spark.readStream.format("kafka")
            .option("kafka.bootstrap.servers", brokers)
            .options(**kafka_options())
            .option("subscribe", "payments")
            .option("startingOffsets", "earliest")
            .load()
        )
        writer = events.writeStream.option(
            "checkpointLocation", checkpoint
        ).foreachBatch(self.ingest)
        if os.getenv("RUN_ONCE") == "1":
            writer = writer.trigger(availableNow=True)
        query = writer.start()
        if not os.getenv("PUSHGATEWAY_URL"):
            query.awaitTermination()
            return
        last_batch = None
        while True:
            finished = query.awaitTermination(5)
            progress = query.lastProgress
            if progress and progress.batchId != last_batch and progress.sources:
                last_batch = progress.batchId
                lag = kafka_lag(progress.sources[0])
                if lag is not None:
                    push_stream(kafka_lag_records=lag)
            if finished:
                return


if __name__ == "__main__":
    with spark_session(kafka=True) as spark:
        if os.getenv("LAKE_MODE") == "eks":
            brokers = os.environ["KAFKA_BOOTSTRAP_SERVERS"]
            checkpoint = spark.conf.get("spark.sql.streaming.checkpointLocation")
            if not checkpoint or not checkpoint.startswith("s3a://"):
                raise ValueError("Set an S3A checkpoint path for EKS")
        else:
            brokers = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
            checkpoint = os.getenv("CHECKPOINT_PATH", ".local/checkpoints/payments")
        PaymentStream(spark).run(brokers, checkpoint)
