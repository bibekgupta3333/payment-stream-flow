import json
import os
from pathlib import Path
from unittest.mock import patch

import pytest

from scripts import iceberg_jar


@pytest.mark.skipif(
    not os.getenv("ICEBERG_JAR") and not iceberg_jar.LOCAL.is_file(),
    reason="Run make setup to install the Iceberg test runtime",
)
def test_replay_correction_delete_and_quality_gate(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    pytest.importorskip("pyspark")
    from jobs.gold import GoldPublisher
    from jobs.spark import local_spark
    from jobs.stream import PaymentStream

    monkeypatch.setenv("ICEBERG_JAR", str(iceberg_jar.resolve(False)))
    monkeypatch.setenv("PUSHGATEWAY_URL", "http://gateway:9091")
    monkeypatch.delenv("LAKE_MODE", raising=False)
    with local_spark(tmp_path) as spark, patch("jobs.stream.urlopen") as stream_push:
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

        first_batch = (
            correction,
            base,
            dict(base, amountCents=1.5),
            dict(correction, amountCents=901),
            dict(base, id="wrong-key"),
            dict(base, eventTime="2025-01-01T00:00:00"),
            dict(base, op="DELETE", status=None),
        )
        # Simulate worker loss between table commits. The source replays the same offsets.
        with (
            patch.object(stream, "_silver", side_effect=RuntimeError("interrupted")),
            pytest.raises(RuntimeError, match="interrupted"),
        ):
            ingest(0, *first_batch)
        stream_push.assert_not_called()
        assert spark.table("lake.payments.silver").isEmpty()
        assert spark.table("lake.payments.bronze").count() == len(first_batch)
        ingest(0, *first_batch)
        ingest(0, *first_batch)
        ingest(len(first_batch), correction, dict(correction, amountCents=902))
        assert spark.table("lake.payments.bronze").count() == len(first_batch) + 2
        receipt = stream_push.call_args.args[0]
        assert b"payment_rejected_rows 1\n" in receipt.data
        assert b"payment_last_ingest_seconds " in receipt.data
        rejects = spark.sql("""
            SELECT validation_error, count(*) FROM lake.payments.bronze
            WHERE validation_error IS NOT NULL GROUP BY validation_error
        """)
        assert dict(rejects.collect()) == {"invalid image": 4, "same-time conflict": 2}
        assert spark.sql("SELECT amount_cents FROM lake.payments.silver").collect() == [
            (900,)
        ]

        # Simulate a lost HTTP acknowledgement after commit. Retry must reuse the
        # original commit timestamp and payload without writing a second snapshot.
        first = publisher.silver_snapshot()
        with (
            patch("jobs.gold.urlopen", side_effect=TimeoutError) as failed,
            pytest.raises(TimeoutError),
        ):
            publisher.publish(first)
        with patch("jobs.gold.urlopen") as pushed:
            publisher.publish(first)
        request = pushed.call_args.args[0]
        assert request.full_url == "http://gateway:9091/metrics/job/payment_gold"
        assert request.get_method() == "PUT"
        assert request.data == failed.call_args.args[0].data
        metrics = dict(line.split() for line in request.data.decode().splitlines())
        commit = float(metrics["payment_gold_commit_timestamp_seconds"])
        assert int(metrics["payment_gold_sample_size"]) == 1
        assert float(metrics["payment_gold_freshness_seconds"]) == pytest.approx(
            commit - 1735776000, abs=1e-6
        )
        assert spark.table("lake.payments.gold.snapshots").count() == 1
        assert spark.sql(
            "SELECT settlement_cents FROM lake.payments.gold"
        ).collect() == [(900,)]
        ingest(10, delete)
        ingest(11, correction)
        with patch("jobs.gold.urlopen") as pushed:
            publisher.publish()
            pushed.assert_not_called()
        assert spark.table("lake.payments.gold").isEmpty()
        with pytest.raises(ValueError, match="superseded"):
            publisher.publish(first)
        # At N=20 the 19th latency is the second oldest event. Include a declined row.
        spark.sql("""
            INSERT INTO lake.payments.silver
            SELECT concat('payment_', id), 500, 'USD', IF(id=1, 'DECLINED', 'SETTLED'),
                   timestamp_seconds(1735776000 + id), 'UPSERT' FROM range(20)
        """)
        with patch("jobs.gold.urlopen") as pushed:
            publisher.publish()
        metrics = dict(
            line.split() for line in pushed.call_args.args[0].data.decode().splitlines()
        )
        assert int(metrics["payment_gold_sample_size"]) == 20
        commit = float(metrics["payment_gold_commit_timestamp_seconds"])
        assert float(metrics["payment_gold_freshness_seconds"]) == pytest.approx(
            commit - 1735776001, abs=1e-6
        )
        assert (
            spark.sql("SELECT sum(settlement_cents) FROM lake.payments.gold").first()[0]
            == 9500
        )
        spark.sql("UPDATE lake.payments.silver SET amount_cents = -1")
        with pytest.raises(ValueError, match="Invalid silver"):
            publisher.publish()


def test_cluster_disallows_plaintext_and_escapes_scram(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    pytest.importorskip("pyspark")
    from jobs.spark import kafka_options

    monkeypatch.setenv("LAKE_MODE", "eks")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "PLAINTEXT")
    with pytest.raises(ValueError):
        kafka_options()
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_USERNAME", "local")
    monkeypatch.setenv("KAFKA_PASSWORD", 'a"b')
    options = kafka_options()
    assert options["kafka.sasl.mechanism"] == "SCRAM-SHA-512"
    assert r'password="a\"b";' in options["kafka.sasl.jaas.config"]


def test_kafka_lag_when_offsets_are_available() -> None:
    pytest.importorskip("pyspark")
    from jobs.stream import kafka_lag

    assert kafka_lag({}) is None
    assert kafka_lag({"metrics": {"maxOffsetsBehindLatest": "3"}}) == 3
    assert (
        kafka_lag(
            {
                "latestOffset": '{"payments":{"0":7,"1":21}}',
                "endOffset": '{"payments":{"0":5,"1":17}}',
            }
        )
        == 6
    )
