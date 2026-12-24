"""Start with uv run uvicorn apps.api:app and visit /docs."""

from collections import deque
from datetime import datetime, timezone
from uuid import uuid4

from confluent_kafka import KafkaException
from fastapi import FastAPI, HTTPException

from shared.payment import Payment, Publisher

app = FastAPI(title="Paymnet Stream Flow")
publisher = Publisher()
receipts = deque(maxlen=30)


@app.get("/health")
def health():
    return {"status": "up"}


@app.get("/")
def recent():
    return list(receipts)


@app.post("/payments")
def submit(payment: Payment):
    try:
        delivery = publisher.send(payment)
    except (BufferError, KafkaException, RuntimeError) as exc:
        raise HTTPException(
            503, "Delivery unconfirmed. Check before retrying."
        ) from exc
    receipt = {"delivery": delivery, "payment": payment}
    receipts.appendleft(receipt)
    return receipt


@app.post("/demo")
def demo():
    return submit(
        Payment(
            id=uuid4().hex,
            amountCents=14428,
            currency="USD",
            status="SETTLED",
            eventTime=datetime.now(timezone.utc),
            op="UPSERT",
        )
    )
