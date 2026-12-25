"""Live local check. Run python -m tests.local_flow with the Compose stack running."""

import json
import os
import subprocess
import sys
from datetime import UTC, datetime
from uuid import uuid4

from fastapi.testclient import TestClient


def process(payment_id: str) -> str:
    for job in ("stream", "gold"):
        subprocess.run([sys.executable, "-m", f"jobs.{job}"], check=True)
    subprocess.run(["scripts/check-trino.sh"], check=True)
    query = f"SELECT settlement_cents FROM lake.payments.gold WHERE id='{payment_id}'"
    return subprocess.check_output(
        [
            "docker",
            "compose",
            "exec",
            "-T",
            "trino",
            "trino",
            "--execute",
            query,
            "--output-format",
            "TSV",
        ],
        text=True,
    ).strip()


def main():
    os.environ.update(
        KAFKA_BOOTSTRAP_SERVERS="127.0.0.1:9092",
        KAFKA_SECURITY_PROTOCOL="PLAINTEXT",
        LAKE_MODE="local",
        RUN_ONCE="1",
        WAREHOUSE=".local/warehouse",
        CHECKPOINT_PATH=".local/checkpoints/payments",
        SPARK_LOCAL_IP="127.0.0.1",
        PUSHGATEWAY_URL="http://127.0.0.1:9091",
    )
    os.environ.pop("SILVER_SNAPSHOT_ID", None)
    from apps.api import app

    client = TestClient(app)
    first = {
        "id": uuid4().hex,
        "amountCents": 14428,
        "currency": "USD",
        "op": "UPSERT",
        "status": "SETTLED",
        "eventTime": datetime.now(UTC).isoformat(),
    }

    def send(payment):
        response = client.post("/payments", json=payment)
        response.raise_for_status()
        assert response.json()["delivery"] == "kafka"

    send(first)
    assert process(first["id"]) == "14428"
    send(dict(first, status="DECLINED", eventTime=datetime.now(UTC).isoformat()))
    assert process(first["id"]) == "0"
    send(dict(first, op="DELETE", eventTime=datetime.now(UTC).isoformat()))
    send(first)
    assert process(first["id"]) == ""
    print(
        json.dumps(
            {"settled": 14428, "declined": 0, "deleted_after_stale_replay": True}
        )
    )


if __name__ == "__main__":
    main()
