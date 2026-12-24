"""Small control-plane operations. No Spark or Airflow imports at DAG parse time."""

import json
import os
import subprocess
import sys
from pathlib import Path
from urllib.parse import urlsplit
from urllib.request import ProxyHandler, Request, build_opener


def silver_snapshot() -> str | None:
    if os.getenv("LAKE_MODE") == "eks":
        import boto3

        glue = boto3.client("glue")
        try:
            response = glue.get_table(DatabaseName="payments", Name="silver")
        except glue.exceptions.EntityNotFoundException:
            return None
        uri = urlsplit(response["Table"]["Parameters"]["metadata_location"])
        if uri.scheme != "s3" or uri.netloc != os.environ["LAKE_BUCKET"]:
            raise ValueError("Unexpected silver metadata location")
        data = boto3.client("s3").get_object(
            Bucket=uri.netloc, Key=uri.path.lstrip("/")
        )
        metadata = json.loads(data["Body"].read())
    else:
        directory = (
            Path(os.getenv("WAREHOUSE", ".local/warehouse"))
            / "payments/silver/metadata"
        )
        hint = directory / "version-hint.text"
        if not hint.exists():
            return None
        version = int(hint.read_text())
        metadata = json.loads((directory / f"v{version}.metadata.json").read_text())

    current = metadata.get("current-snapshot-id")
    return str(current) if current not in (None, -1) else None


def pending_snapshot(cursor: str | None) -> str | None:
    current = silver_snapshot()
    return current if current != cursor else None


def run_job(action: str, snapshot: str | None = None) -> None:
    if action not in ("gold", "compact", "expire", "orphans"):
        raise ValueError(action)
    env = os.environ.copy()
    if snapshot:
        env["SILVER_SNAPSHOT_ID"] = snapshot
    if env.get("LAKE_MODE") == "eks":
        command = ["/opt/payments/infra/submit.sh", action]
    else:
        python = env.get("PAYMENT_PYTHON", sys.executable)
        command = (
            [python, "-m", "jobs.gold"]
            if action == "gold"
            else [python, "-m", "jobs.maintenance", action]
        )
    try:
        subprocess.run(command, check=True, env=env)
    except subprocess.CalledProcessError:
        report_job(action, False)
        raise
    report_job(action, True)


def report_job(action: str, success: bool) -> None:
    endpoint = os.getenv("PUSHGATEWAY_URL")
    if endpoint:
        request = Request(
            f"{endpoint.rstrip('/')}/metrics/job/payment_tasks/action/{action}",
            data=f"payment_job_success {int(success)}\n".encode(),
            method="PUT",
        )
        # Direct internal endpoint. macOS system proxy discovery can stall a forked worker.
        with build_opener(ProxyHandler({})).open(request, timeout=5):
            pass
