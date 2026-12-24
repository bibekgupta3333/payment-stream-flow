import os
import sys
from pathlib import Path

from pyspark.sql import DataFrame, SparkSession

ICEBERG = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1"
KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"
FIELDS = "id STRING, amount_cents BIGINT, currency STRING, status STRING, event_time TIMESTAMP"
VALID = """
    trim(id) <> '' AND amount_cents > 0 AND currency = 'USD'
    AND status IN ('SETTLED', 'DECLINED') AND op IN ('UPSERT', 'DELETE')
    AND event_time IS NOT NULL
"""


def local_spark(warehouse: Path, kafka: bool = False) -> SparkSession:
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.master("local[2]")
        .appName("payments")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", "2")
        .config(
            "spark.sql.extensions",
            "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
        )
        .config("spark.sql.catalog.lake", "org.apache.iceberg.spark.SparkCatalog")
        .config("spark.sql.catalog.lake.cache-enabled", "false")
        .config("spark.sql.catalog.lake.type", "hadoop")
        .config("spark.sql.catalog.lake.warehouse", warehouse.resolve().as_uri())
    )
    packages = [KAFKA] if kafka else []
    if jar := os.getenv("ICEBERG_JAR"):
        builder = builder.config("spark.jars", jar)
    else:
        packages.append(ICEBERG)
    if packages:
        builder = builder.config("spark.jars.packages", ",".join(packages))
    return builder.getOrCreate()


class PaymentStream:
    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark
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
        sql(f"""
            CREATE OR REPLACE TEMP VIEW changes AS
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
            SELECT *, IF({VALID} AND key = id AND
                schema_of_variant(variant_get(payload, '$.amountCents')) = 'BIGINT', NULL, 'invalid image')
                AS validation_error
            FROM parsed
        """)
        # Both merges must finish before Spark advances the checkpoint.
        sql("""
            MERGE INTO lake.payments.bronze b USING changes c
            ON b.topic=c.topic AND b.partition=c.partition AND b.offset=c.offset
            WHEN NOT MATCHED THEN INSERT
                (topic, partition, offset, key, raw, payload, ingested_at, validation_error) VALUES
                (c.topic, c.partition, c.offset, c.key, c.raw, c.payload, current_timestamp(), c.validation_error)
        """)
        sql("""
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
            .option("subscribe", "payments")
            .option("startingOffsets", "earliest")
            .load()
        )
        writer = events.writeStream.option(
            "checkpointLocation", checkpoint
        ).foreachBatch(self.ingest)
        if os.getenv("RUN_ONCE") == "1":
            writer = writer.trigger(availableNow=True)
        writer.start().awaitTermination()


if __name__ == "__main__":
    with local_spark(
        Path(os.getenv("WAREHOUSE", ".local/warehouse")), kafka=True
    ) as spark:
        PaymentStream(spark).run(
            os.getenv("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
            os.getenv("CHECKPOINT_PATH", ".local/checkpoints/payments"),
        )
