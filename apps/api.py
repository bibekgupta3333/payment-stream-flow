"""Start with uv run uvicorn apps.api:app and visit /."""

import os
from collections import deque
from datetime import UTC, datetime
from pathlib import Path
from typing import Literal
from urllib.parse import urlencode
from uuid import uuid4

from confluent_kafka import KafkaException
from fastapi import Depends, FastAPI, HTTPException, Request
from fastapi.responses import RedirectResponse
from fastapi.staticfiles import StaticFiles
from fastapi.templating import Jinja2Templates

from apps.monitor import Monitor, http_url
from shared.payment import Payment
from shared.publisher import Publisher

app = FastAPI(title="Paymnet Stream Flow")
base = Path(__file__).parent
app.mount("/static", StaticFiles(directory=base / "static"), name="static")
templates = Jinja2Templates(directory=base / "templates")
Outcome = Literal["ALL", "SETTLED", "DECLINED"]
publisher = Publisher()
receipts = deque(maxlen=30)


@app.get("/health")
def health():
    return {"status": "up"}


@app.get("/")
def recent(
    request: Request, outcome: Outcome = "ALL", sent: str = "", failed: bool = False
):
    items = list(receipts)
    accept = request.headers.get("accept", "")
    if "text/html" not in accept or "application/json" in accept:
        return items
    ack = next((item for item in items if item["payment"].id == sent), None)
    return templates.TemplateResponse(
        request=request,
        name="index.html",
        context={
            "items": [
                item
                for item in items
                if outcome == "ALL" or item["payment"].status == outcome
            ],
            "ack": ack,
            "failed": failed,
            "outcome": outcome,
            "mode": "Kafka" if publisher.producer is not None else "Local demo",
            "gold": Monitor(os.getenv("PROMETHEUS_URL", "")).read(),
            "grafana": http_url(os.getenv("GRAFANA_URL", "")),
        },
        headers={
            "Cache-Control": "no-store",
            "Vary": "Accept",
            "Content-Security-Policy": "default-src 'self'; form-action 'self'; frame-ancestors 'none'",
        },
    )


def check_origin(request: Request) -> None:
    origin = request.headers.get("origin")
    if request.headers.get("sec-fetch-site") == "cross-site" or (
        origin and origin != str(request.base_url).rstrip("/")
    ):
        raise HTTPException(403, "Cross-origin submission rejected")


@app.post("/console/demo", include_in_schema=False)
def send_demo(request: Request, outcome: Outcome = "ALL"):
    check_origin(request)
    params = {"outcome": outcome}
    try:
        params["sent"] = demo()["payment"].id
    except HTTPException:
        params["failed"] = "true"
    return RedirectResponse("/?" + urlencode(params), status_code=303)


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


@app.post("/demo", dependencies=[Depends(check_origin)])
def demo():
    return submit(
        Payment(
            id=uuid4().hex,
            amountCents=14428,
            currency="USD",
            status="SETTLED",
            eventTime=datetime.now(UTC),
            op="UPSERT",
        )
    )
