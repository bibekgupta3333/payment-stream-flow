import pytest
from fastapi.testclient import TestClient

from apps import api
from jobs.replay import amount_cents
from shared.publisher import Publisher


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


HTML = {"accept": "text/html"}


def test_console_filter_and_redirect(client, monkeypatch):
    monkeypatch.delenv("PROMETHEUS_URL", raising=False)
    monkeypatch.setenv("GRAFANA_URL", "javascript:alert(1)")
    initial = client.get("/", headers=HTML).text
    assert "Gold monitoring unavailable" in initial
    assert "Open in Grafana" not in initial
    assert "No receipts yet" in initial
    result = client.post("/console/demo?outcome=DECLINED", headers=HTML)
    assert result.history[0].status_code == 303
    assert "Recorded locally" in result.text
    assert "Show all" in result.text
    assert "144.28" not in result.text
    data = client.get("/", headers={"accept": "application/json"}).json()
    assert len(data) == 1
    payment = data[0]["payment"]
    payment.update(status="DECLINED", id="a" * 80, amountCents=2**63 - 1)
    assert client.post("/payments", json=payment).status_code == 200
    filtered = client.get("/?outcome=DECLINED", headers=HTML).text
    assert "92,233,720,368,547,758.07" in filtered
    assert "144.28" not in filtered


def test_console_failure_and_origin(client, monkeypatch):
    monkeypatch.delenv("PROMETHEUS_URL", raising=False)
    for path in ["/demo", "/console/demo"]:
        assert (
            client.post(path, headers={"origin": "https://other.example"}).status_code
            == 403
        )

    def fail(payment):
        raise RuntimeError("timeout")

    monkeypatch.setattr(api.publisher, "send", fail)
    response = client.post("/console/demo", headers=HTML)
    assert "Delivery unconfirmed" in response.text
    assert "Gold monitoring unavailable" in response.text
    assert client.get("/").json() == []


@pytest.mark.parametrize(
    "latency,age,status",
    [
        (3599, 600, "Within target"),
        (3600, 1, "Over target"),
        (10, 601, "Stale"),
        ("NaN", 1, "Gold monitoring unavailable"),
    ],
)
def test_monitor(monkeypatch, latency, age, status):
    import io
    import json

    from apps import monitor

    metrics = {monitor.FRESHNESS: latency, monitor.SIZE: 12, monitor.COMMIT: 1000}
    results = [
        {"metric": {"__name__": name}, "value": [1000, str(value)]}
        for name, value in metrics.items()
    ]

    def query(url, timeout):
        assert url.startswith("http://prom/api/v1/query?")
        return io.BytesIO(
            json.dumps({"status": "success", "data": {"result": results}}).encode()
        )

    monkeypatch.setattr(monitor, "urlopen", query)
    reader = monitor.Monitor("http://prom/", lambda: 1000 + age)
    assert reader.read().status == status
    results.pop()
    assert reader.read().status == "Gold monitoring unavailable"
    results.clear()
    assert reader.read().status == "No publication yet"
