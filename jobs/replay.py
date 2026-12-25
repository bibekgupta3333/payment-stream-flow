"""Replay 100 synthetic payments. Without Kafka, print a JSON preview."""

import argparse
import hashlib
import re
import sys
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from uuid import uuid4

from shared.payment import Payment
from shared.publisher import Publisher

DATASET = "stephenhib/synthetic-payment-transactions"
REVISION = "0632c16cc1e0c9c7d549347bf8bcfdc5c52c52a3"


def amount_cents(text: str) -> int:
    amounts = re.findall(r"(?:^|\s)\$:(\d+\.\d{2})(?=\s|$)", text)
    if len(amounts) != 1 or text.count("$:") != 1:
        raise ValueError("Expected one dollar amount with two decimals")
    return int(Decimal(amounts[0]) * 100)


def generate(run: str):
    from huggingface_hub import hf_hub_download
    from pyarrow import parquet

    path = hf_hub_download(
        DATASET,
        "data/test-00000-of-00001.parquet",
        repo_type="dataset",
        revision=REVISION,
    )
    rows = parquet.read_table(path, columns=["txn_text", "is_approved"])
    with open(path, "rb") as source:
        checksum = hashlib.file_digest(source, "sha256").hexdigest()
    print(f"{DATASET}@{REVISION} sha256={checksum}", file=sys.stderr)
    sent = 0
    for index, row in enumerate(rows.to_pylist()):
        approved = row["is_approved"]
        if approved is None:
            print(f"Row {index}: missing approval", file=sys.stderr)
            continue
        try:
            payment = Payment(
                id=f"{run}-{index}",
                amountCents=amount_cents(row["txn_text"] or ""),
                currency="USD",
                status="SETTLED" if approved else "DECLINED",
                eventTime=datetime.now(UTC),
                op="UPSERT",
            )
        except ValueError:
            print(f"Row {index}: invalid amount", file=sys.stderr)
            continue
        yield payment
        sent += 1
        if sent == 100:
            return
    raise ValueError("Fewer than 100 valid payments")


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--run", default=uuid4().hex, help="Reuse this ID to retry the same images"
    )
    run = parser.parse_args().run
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", run):
        parser.error("Use a short alphanumeric run ID")
    directory = Path(".local/replays")
    directory.mkdir(parents=True, exist_ok=True)
    manifest = directory / f"{run}.jsonl"
    if not manifest.exists():
        payload = "".join(p.model_dump_json() + "\n" for p in generate(run))
        with manifest.open("x") as output:
            output.write(payload)
    print(f"Replay {manifest}", file=sys.stderr)
    payments = [
        Payment.model_validate_json(row) for row in manifest.read_text().splitlines()
    ]
    if len(payments) != 100:
        raise ValueError("Incomplete replay manifest")
    publisher = Publisher()
    for payment in payments:
        if publisher.send(payment) == "local":
            print(payment.model_dump_json())


if __name__ == "__main__":
    main()
