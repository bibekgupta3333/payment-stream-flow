import pytest
from fastapi.testclient import TestClient

from apps import api
from jobs.replay import amount_cents
from shared.payment import Publisher


@pytest.fixture
def client(monkeypatch):
    monkeypatch.delenv("KAFKA_BOOTSTRAP_SERVERS", raising=False)
    monkeypatch.setattr(api, "publisher", Publisher())
    api.receipts.clear()
    return TestClient(api.app)


def test_demo_and_delete(client):
    receipt = client.post("/demo").json()
    assert receipt["delivery"] == "local"
    payment = receipt["payment"]
    payment.update(op="DELETE", eventTime="2099-01-01T00:00:00Z")
    assert client.post("/payments", json=payment).status_code == 200
    assert client.get("/").json()[0]["payment"] == payment


@pytest.mark.parametrize("amount", [0, -1, 2.5, True, "100"])
def test_invalid_amount(client, amount):
    payment = client.post("/demo").json()["payment"]
    payment["amountCents"] = amount
    assert client.post("/payments", json=payment).status_code == 422


def test_no_receipt_on_timeout(client, monkeypatch):
    def fail(payment):
        raise RuntimeError("timeout")

    monkeypatch.setattr(api.publisher, "send", fail)
    assert client.post("/demo").status_code == 503
    assert client.get("/").json() == []


def test_dataset_amount():
    assert amount_cents("T:00 $:144.28 C:C/A") == 14428
    for invalid in ("", "$:1.111", "$:1.00 $:2.00"):
        with pytest.raises(ValueError):
            amount_cents(invalid)
