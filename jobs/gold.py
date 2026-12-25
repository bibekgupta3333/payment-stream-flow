"""Serialize publication per lake. An Iceberg commit carries its own metric inputs."""

import os
import time
from pathlib import Path
from urllib.request import Request, urlopen

from pyspark.sql import Row, SparkSession
from pyspark.sql.functions import lit

from jobs.schema import FIELDS, VALID
from jobs.spark import spark_session


class GoldPublisher:
    def __init__(self, spark: SparkSession) -> None:
        self.sql = spark.sql

    def silver_snapshot(self) -> int | None:
        row = self.sql("""
            SELECT snapshot_id FROM lake.payments.silver.refs WHERE name='main'
        """).first()
        return row.snapshot_id if row else None

    def _last_commit(self) -> Row | None:
        return self.sql("""
            SELECT summary, unix_micros(committed_at) AS committed_us
            FROM lake.payments.gold.snapshots JOIN lake.payments.gold.history USING (snapshot_id)
            WHERE is_current_ancestor AND summary['silver_snapshot_id'] IS NOT NULL
            ORDER BY made_current_at DESC LIMIT 1
        """).first()

    def publish(self, source: int | None = None) -> int | None:
        source = source if source is not None else self.silver_snapshot()
        if source is None:
            return None
        self.sql(f"""
            CREATE TABLE IF NOT EXISTS lake.payments.gold
            ({FIELDS}, settlement_cents BIGINT, published_at TIMESTAMP)
            USING iceberg TBLPROPERTIES ('format-version'='3')
        """)
        previous = self._last_commit()
        if previous and int(previous.summary["silver_snapshot_id"]) == source:
            # The previous attempt may have lost the push after committing.
            self._push(previous)
            return source
        snapshot = self.sql(f"""
            SELECT unix_micros(made_current_at) AS source_us
            FROM lake.payments.silver.history
            WHERE is_current_ancestor AND snapshot_id = {source}
        """).first()
        if snapshot is None or (
            previous and snapshot.source_us <= int(previous.summary["source_us"])
        ):
            raise ValueError(f"Expired or superseded silver snapshot {source}")
        self.sql(f"""
            CREATE OR REPLACE TEMP VIEW checked AS
            SELECT * FROM lake.payments.silver VERSION AS OF {source}
        """)
        invalid = self.sql(f"""
            SELECT id FROM checked GROUP BY id
            HAVING count(*) <> 1 OR NOT every(coalesce({VALID} AND event_time <= current_timestamp(), false))
        """)
        if not invalid.isEmpty():
            raise ValueError(f"Invalid silver snapshot {source}")
        self.sql("""
            CREATE OR REPLACE TEMP VIEW delta AS
            SELECT s.*, g.published_at AS prior, g.event_time AS prior_time
            FROM checked s LEFT JOIN lake.payments.gold g ON s.id=g.id
        """)
        # Ascending latency is descending event time, with the same commit for every row.
        stats = self.sql("""
            SELECT count_if(op='DELETE') AS deletes, count_if(op='UPSERT') AS samples,
                   CAST(percentile_disc(0.95) WITHIN GROUP (ORDER BY unix_micros(event_time) DESC)
                       FILTER (WHERE op='UPSERT') AS BIGINT) AS event_us
            FROM delta
            WHERE (op='DELETE' AND prior_time IS NOT NULL)
               OR (op='UPSERT' AND NOT (event_time <=> prior_time))
        """).first()
        if not stats.samples and not stats.deletes:
            return source

        # A single atomic replacement suits the small demo and lets Iceberg commit
        # the source ID and metric inputs with the rows, including delete-only runs.
        published_us = time.time_ns() // 1000
        gold = self.sql(f"""
            SELECT id, amount_cents, currency, status, event_time,
                IF(status='SETTLED', amount_cents, 0) AS settlement_cents,
                IF(event_time=prior_time, prior, timestamp_micros({published_us})) AS published_at
            FROM delta WHERE op='UPSERT'
        """)
        writer = gold.writeTo("lake.payments.gold")
        for key, value in {
            "silver_snapshot_id": source,
            "source_us": snapshot.source_us,
            "published_us": published_us,
            **stats.asDict(),
        }.items():
            writer.option(f"snapshot-property.{key}", str(value))
        writer.overwrite(lit(True))
        committed = self._last_commit()
        if not committed or int(committed.summary["silver_snapshot_id"]) != source:
            raise RuntimeError("Missing gold publication summary")
        self._push(committed)
        return source

    @staticmethod
    def _push(commit: Row) -> None:
        gateway = os.getenv("PUSHGATEWAY_URL")
        samples = int(commit.summary["samples"])
        if not gateway or not samples:
            return
        latency = (commit.committed_us - int(commit.summary["event_us"])) / 1_000_000
        if latency < 0:
            raise ValueError("Negative freshness. Check clock synchronization")
        metrics = {
            "freshness_seconds": latency,
            "commit_timestamp_seconds": commit.committed_us / 1_000_000,
            "sample_size": samples,
        }
        body = "".join(
            f"payment_gold_{name} {value}\n" for name, value in metrics.items()
        )
        request = Request(
            gateway.rstrip("/") + "/metrics/job/payment_gold",
            data=body.encode(),
            method="PUT",
            headers={"Content-Type": "text/plain; version=0.0.4"},
        )
        with urlopen(request, timeout=10):
            pass


if __name__ == "__main__":
    with spark_session() as spark:
        requested = os.getenv("SILVER_SNAPSHOT_ID")
        source = GoldPublisher(spark).publish(int(requested) if requested else None)
        print(f"SILVER_SNAPSHOT_ID={source}")
        if source is not None and os.getenv("LAKE_MODE") != "eks":
            query = Path(__file__).resolve().parents[1] / "sql" / "check_gold.sql"
            spark.sql(query.read_text()).show()
