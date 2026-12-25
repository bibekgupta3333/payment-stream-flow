import json
import subprocess
from unittest.mock import patch

import pytest

from shared.control import pending_snapshot, run_job
from shared.publisher import Publisher


def test_detector_compares_identity_not_size(tmp_path, monkeypatch):
    monkeypatch.delenv("LAKE_MODE", raising=False)
    monkeypatch.setenv("WAREHOUSE", str(tmp_path))
    metadata = tmp_path / "payments/silver/metadata"
    metadata.mkdir(parents=True)
    assert pending_snapshot(None) is None
    (metadata / "version-hint.text").write_text("2")
    (metadata / "v2.metadata.json").write_text(json.dumps({"current-snapshot-id": 9}))
    assert pending_snapshot("12") == "9"
    assert pending_snapshot("9") is None


def test_submit_pins_snapshot_and_propagates_failure(monkeypatch):
    monkeypatch.setenv("LAKE_MODE", "eks")
    monkeypatch.delenv("PUSHGATEWAY_URL", raising=False)
    with (
        patch(
            "shared.control.subprocess.run",
            side_effect=subprocess.CalledProcessError(1, "spark"),
        ) as submit,
        pytest.raises(subprocess.CalledProcessError),
    ):
        run_job("gold", "42")
    assert submit.call_args.kwargs["env"]["SILVER_SNAPSHOT_ID"] == "42"
    assert submit.call_args.args[0][-1] == "gold"


def test_broker_auth_requires_both_credentials(monkeypatch):
    monkeypatch.setenv("KAFKA_BOOTSTRAP_SERVERS", "broker:9096")
    monkeypatch.setenv("KAFKA_SECURITY_PROTOCOL", "SASL_SSL")
    monkeypatch.setenv("KAFKA_USERNAME", "producer")
    monkeypatch.delenv("KAFKA_PASSWORD", raising=False)
    with pytest.raises(KeyError):
        Publisher()
    monkeypatch.setenv("KAFKA_PASSWORD", "fixture")
    with patch("shared.publisher.Producer") as producer:
        Publisher()
    assert producer.call_args.args[0]["sasl.mechanism"] == "SCRAM-SHA-512"


def test_glue_snapshot_uses_warehouse_metadata(monkeypatch):
    import io
    import sys
    from unittest.mock import MagicMock

    monkeypatch.setenv("LAKE_MODE", "eks")
    monkeypatch.setenv("LAKE_BUCKET", "sandbox")
    sdk = MagicMock()
    monkeypatch.setitem(sys.modules, "boto3", sdk)
    client = sdk.client.return_value
    params = {
        "metadata_location": "s3://sandbox/warehouse/payments.db/silver/metadata/v1.json"
    }
    client.get_table.return_value = {"Table": {"Parameters": params}}
    client.get_object.return_value = {
        "Body": io.BytesIO(b'{"current-snapshot-id": 123}')
    }
    assert pending_snapshot("42") == "123"
    client.get_object.assert_called_once_with(
        Bucket="sandbox", Key="warehouse/payments.db/silver/metadata/v1.json"
    )
    params["metadata_location"] = "s3://unrelated/metadata/v1.json"
    with pytest.raises(ValueError):
        pending_snapshot(None)
