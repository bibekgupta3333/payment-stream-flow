"""Replay 100 synthetic payments. Without Kafka, print a JSON preview."""

import re
from datetime import datetime, timezone
from decimal import Decimal
from uuid import uuid4

from shared.payment import Payment, Publisher

DATASET = "stephenhib/synthetic-payment-transactions"
REVISION = "0632c16cc1e0c9c7d549347bf8bcfdc5c52c52a3"


def amount_cents(text: str) -> int:
    amounts = re.findall(r"(?:^|\s)\$:(\d+\.\d{2})(?=\s|$)", text)
    if len(amounts) != 1 or text.count("$:") != 1:
        raise ValueError("Expected one dollar amount with two decimals")
    return int(Decimal(amounts[0]) * 100)


def main():
    from huggingface_hub import hf_hub_download
    import pyarrow.parquet as parquet

    path = hf_hub_download(
        DATASET,
        "data/test-00000-of-00001.parquet",
        repo_type="dataset",
        revision=REVISION,
    )
    rows = parquet.read_table(path, columns=["txn_text", "is_approved"])
    publisher = Publisher()
    run = uuid4().hex
    sent = 0
    for index, row in enumerate(rows.to_pylist()):
        approved = row["is_approved"]
        if approved is None:
            continue
        try:
            payment = Payment(
                id=f"{run}-{index}",
                amountCents=amount_cents(row["txn_text"] or ""),
                currency="USD",
                status="SETTLED" if approved else "DECLINED",
                eventTime=datetime.now(timezone.utc),
                op="UPSERT",
            )
        except ValueError:
            continue
        if publisher.send(payment) == "local":
            print(payment.model_dump_json())
        sent += 1
        if sent == 100:
            return
    raise ValueError("Fewer than 100 valid payments")


if __name__ == "__main__":
    main()
