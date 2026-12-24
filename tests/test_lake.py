import json
import os
from pathlib import Path

import pytest


@pytest.mark.skipif(
    not os.getenv("ICEBERG_JAR"), reason="Set ICEBERG_JAR to test local Iceberg"
)
def test_replay_correction_delete_and_quality_gate(tmp_path: Path) -> None:
    pytest.importorskip("pyspark")
    from jobs.gold import GoldPublisher
    from jobs.stream import PaymentStream, local_spark

    with local_spark(tmp_path) as spark:
        stream = PaymentStream(spark)
        publisher = GoldPublisher(spark)
        schema = "topic STRING, partition INT, offset LONG, key STRING, value STRING"
        base = {
            "id": "a",
            "amountCents": 350,
            "currency": "USD",
            "status": "SETTLED",
            "eventTime": "2025-01-01T00:00:00Z",
            "op": "UPSERT",
        }
        correction = dict(base, amountCents=900, eventTime="2025-01-02T00:00:00Z")
        delete = dict(base, op="DELETE", eventTime="2025-01-03T00:00:00Z")

        batch_session = spark.newSession()

        def ingest(start: int, *changes: dict) -> None:
            rows = [
                ("payments", 0, i, "a", json.dumps(c))
                for i, c in enumerate(changes, start)
            ]
            stream.ingest(batch_session.createDataFrame(rows, schema), start)

        for _ in range(2):
            ingest(0, correction, base, dict(base, amountCents=1.5))
        assert spark.table("lake.payments.bronze").count() == 3
        assert (
            spark.sql(
                "SELECT * FROM lake.payments.bronze WHERE validation_error IS NOT NULL"
            ).count()
            == 1
        )
        publisher.publish()
        assert spark.sql(
            "SELECT settlement_cents FROM lake.payments.gold"
        ).collect() == [(900,)]
        ingest(3, delete)
        ingest(4, correction)
        publisher.publish()
        assert spark.table("lake.payments.gold").isEmpty()
        spark.sql("UPDATE lake.payments.silver SET amount_cents = -1")
        with pytest.raises(ValueError, match="Invalid silver"):
            publisher.publish()
