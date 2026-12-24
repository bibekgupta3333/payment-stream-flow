import os
from pathlib import Path

from pyspark.sql import SparkSession

from jobs.stream import FIELDS, VALID, local_spark


class GoldPublisher:
    def __init__(self, spark: SparkSession) -> None:
        self.spark = spark

    def publish(self) -> None:
        sql = self.spark.sql
        sql(f"""
            CREATE TABLE IF NOT EXISTS lake.payments.gold
            ({FIELDS}, settlement_cents BIGINT, published_at TIMESTAMP)
            USING iceberg TBLPROPERTIES ('format-version'='3')
        """)
        snapshot = sql("""
            SELECT snapshot_id FROM lake.payments.silver.history
            ORDER BY made_current_at DESC LIMIT 1
        """).first()
        if snapshot is None:
            return
        sql(f"""
            CREATE OR REPLACE TEMP VIEW checked AS
            SELECT * FROM lake.payments.silver VERSION AS OF {snapshot.snapshot_id}
        """)
        invalid = sql(f"""
            SELECT id FROM checked GROUP BY id
            HAVING count(*) <> 1 OR NOT every(coalesce({VALID} AND event_time <= current_timestamp(), false))
        """)
        if not invalid.isEmpty():
            raise ValueError(f"Invalid silver snapshot {snapshot.snapshot_id}")
        sql("""
            MERGE INTO lake.payments.gold g USING (
                SELECT *, IF(status = 'SETTLED', amount_cents, 0) AS settlement_cents,
                       current_timestamp() AS published_at FROM checked
            ) s ON g.id = s.id
            WHEN MATCHED AND s.op = 'DELETE' THEN DELETE
            WHEN MATCHED AND s.event_time > g.event_time THEN UPDATE SET *
            WHEN NOT MATCHED AND s.op = 'UPSERT' THEN INSERT *
        """)


if __name__ == "__main__":
    with local_spark(Path(os.getenv("WAREHOUSE", ".local/warehouse"))) as spark:
        GoldPublisher(spark).publish()
        query = Path(__file__).resolve().parents[1] / "sql" / "check_gold.sql"
        spark.sql(query.read_text()).show()
