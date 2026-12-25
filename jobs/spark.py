"""Spark runtime and connector configuration for local and EKS jobs."""

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession

ICEBERG = "org.apache.iceberg:iceberg-spark-runtime-4.0_2.13:1.10.1"
KAFKA = "org.apache.spark:spark-sql-kafka-0-10_2.13:4.0.1"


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


def spark_session(kafka: bool = False) -> SparkSession:
    if os.getenv("LAKE_MODE") == "eks":
        # spark-submit supplies master, dependencies, warehouse and Glue configuration.
        return SparkSession.builder.config(
            "spark.sql.session.timeZone", "UTC"
        ).getOrCreate()
    return local_spark(Path(os.getenv("WAREHOUSE", ".local/warehouse")), kafka)


def kafka_options() -> dict[str, str]:
    eks = os.getenv("LAKE_MODE") == "eks"
    protocol = os.getenv("KAFKA_SECURITY_PROTOCOL", "SSL" if eks else "PLAINTEXT")
    if protocol not in ("SSL", "SASL_SSL") and (eks or protocol != "PLAINTEXT"):
        raise ValueError("MSK requires SSL or SASL_SSL")
    options = {"kafka.security.protocol": protocol}
    if protocol == "SASL_SSL":

        def credential(name: str) -> str:
            return os.environ[name].replace("\\", "\\\\").replace('"', '\\"')

        options["kafka.sasl.mechanism"] = "SCRAM-SHA-512"
        options["kafka.sasl.jaas.config"] = (
            "org.apache.kafka.common.security.scram.ScramLoginModule required "
            f'username="{credential("KAFKA_USERNAME")}" password="{credential("KAFKA_PASSWORD")}";'
        )
    return options
