"""Render the same releases used on EKS without accessing a cluster."""

import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

pytestmark = pytest.mark.skipif(shutil.which("helm") is None, reason="Helm unavailable")
ROOT = Path(__file__).resolve().parents[1] / "infra"
BROKERS = "one.example:9096,two.example:9096"


def render(path: str, namespace: str = "payments", **settings: str) -> dict:
    args = ["helm", "template", "demo", str(ROOT / path), "-n", namespace]
    for key, value in settings.items():
        args.extend(["--set-literal", f"{key}={value}"])
    manifests = subprocess.run(args, check=True, capture_output=True, text=True)
    objects = {}
    for obj in yaml.safe_load_all(manifests.stdout):
        if not obj:
            continue
        key = obj["kind"], obj["metadata"]["name"]
        assert key not in objects and obj["kind"] != "Secret"
        if obj["kind"] != "NodePool":
            assert obj["metadata"]["namespace"] == namespace
        objects[key] = obj
    return objects


def test_application_and_stream_have_separate_lifecycles():
    api = render("charts/payments", image="example/api:1", brokers=BROKERS)
    assert not any(kind == "Job" for kind, _ in api)
    pod = api["Deployment", "payments-api"]["spec"]["template"]["spec"]
    assert not pod["automountServiceAccountToken"]
    env = {v["name"]: v for v in pod["containers"][0]["env"]}
    assert env["KAFKA_BOOTSTRAP_SERVERS"]["value"] == BROKERS
    assert env["KAFKA_SECURITY_PROTOCOL"]["value"] == "SASL_SSL"
    for key in ("KAFKA_USERNAME", "KAFKA_PASSWORD"):
        assert env[key]["valueFrom"]["secretKeyRef"] == {
            "name": "msk-producer",
            "key": key,
        }

    stream = render(
        "charts/stream",
        image="example/spark:1",
        region="us-east-1",
        bucket="example-bucket",
        brokers=BROKERS,
    )
    assert len(stream) == 1
    job = stream["Job", "payments-stream"]["spec"]
    assert job["backoffLimit"] == 0
    submit = job["template"]["spec"]
    assert submit["restartPolicy"] == "Never"
    assert ("ServiceAccount", submit["serviceAccountName"]) in api
    container = submit["containers"][0]
    assert container["command"] == ["/opt/payments/infra/submit.sh", "stream"]
    values = {item["name"]: item["value"] for item in container["env"]}
    assert values["SPARK_IMAGE"] == container["image"]
    assert values["KAFKA_BOOTSTRAP_SERVERS"] == BROKERS


def test_dashboard_and_prometheus_share_the_compose_files():
    stack = render("charts/monitoring")
    config = stack["ConfigMap", "payments-monitoring"]["data"]
    for name, port in {
        "grafana": 3000,
        "pushgateway": 9091,
        "prometheus": 9090,
    }.items():
        service = stack["Service", name]["spec"]
        assert service["ports"][0]["port"] == port
        template = stack["Deployment", name]["spec"]["template"]
        assert template["metadata"]["labels"] == service["selector"]
        for mount in template["spec"]["containers"][0].get("volumeMounts", []):
            key = mount["subPath"]
            assert (
                config[key].strip() == (ROOT / "monitoring" / key).read_text().strip()
            )


def test_spot_pool_matches_spark_selector():
    pool = render("addons/karpenter", nodeClass="sandbox")
    node_pool = pool["NodePool", "payments-spot"]["spec"]
    assert node_pool["limits"]["cpu"] == "2"
    spec = node_pool["template"]["spec"]
    requirements = {item["key"]: item["values"] for item in spec["requirements"]}
    assert requirements["karpenter.k8s.aws/instance-cpu"] == ["2"]
    assert requirements["karpenter.k8s.aws/instance-memory"] == ["8192"]
    assert spec["nodeClassRef"]["name"] == "sandbox"
    assert {
        "key": "karpenter.sh/capacity-type",
        "operator": "In",
        "values": ["spot"],
    } in spec["requirements"]
    assert (
        "karpenter.sh/nodepool payments-spot"
        in (ROOT / "spark/spark-defaults.conf").read_text()
    )


def test_demo_executor_requests():
    lines = (ROOT / "spark/spark-defaults.conf").read_text().splitlines()
    spark = dict(line.split(maxsplit=1) for line in lines if line.startswith("spark."))
    assert spark["spark.executor.instances"] == "1"
    assert spark["spark.kubernetes.executor.request.cores"] == "500m"
    assert spark["spark.executor.memory"] == "1g"
    assert spark["spark.executor.memoryOverhead"] == "512m"


@pytest.mark.parametrize(
    "path,namespace,reason",
    [
        ("charts/stream", "payments", "Set image"),
        ("charts/payments", "payments", "Set image"),
        ("charts/monitoring", "default", "Use --namespace payments"),
    ],
)
def test_missing_configuration_is_rejected(path, namespace, reason):
    with pytest.raises(subprocess.CalledProcessError) as error:
        render(path, namespace)
    assert reason in error.value.stderr
