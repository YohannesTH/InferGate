import shutil
import subprocess
from pathlib import Path

import pytest
import yaml

PROJECT_ROOT = Path(__file__).parents[1]


def _documents(path: Path) -> list[dict]:
    return [
        document
        for document in yaml.safe_load_all(path.read_text(encoding="utf-8"))
        if document is not None
    ]


def test_kubernetes_resources_have_expected_workloads_and_probes() -> None:
    documents = []
    for filename in (
        "mock-backends.yaml",
        "gateway.yaml",
        "monitoring.yaml",
    ):
        documents.extend(_documents(PROJECT_ROOT / "kubernetes" / filename))

    deployments = {
        document["metadata"]["name"]: document
        for document in documents
        if document["kind"] == "Deployment"
    }
    assert {
        "mock-backend-1",
        "mock-backend-2",
        "gateway",
        "prometheus",
        "grafana",
    } <= set(deployments)

    gateway = deployments["gateway"]
    assert gateway["spec"]["replicas"] == 1
    container = gateway["spec"]["template"]["spec"]["containers"][0]
    assert container["image"] == "infergate:latest"
    assert container["readinessProbe"]["httpGet"]["path"] == "/metrics"
    assert container["livenessProbe"]["httpGet"]["path"] == "/openapi.json"
    assert container["envFrom"][0]["configMapRef"]["name"] == "gateway-config"
    assert container["envFrom"][1]["secretRef"]["name"] == (
        "infergate-secrets"
    )

    for name in ("mock-backend-1", "mock-backend-2"):
        container = deployments[name]["spec"]["template"]["spec"]["containers"][0]
        assert container["readinessProbe"]["httpGet"]["path"] == "/health"
        assert container["ports"][0]["containerPort"] == 8001

    services = {
        document["metadata"]["name"]
        for document in documents
        if document["kind"] == "Service"
    }
    assert {
        "mock-backend-1",
        "mock-backend-2",
        "gateway",
        "prometheus",
        "grafana",
    } <= services


def test_kustomization_references_existing_configuration() -> None:
    kustomization = yaml.safe_load(
        (PROJECT_ROOT / "kustomization.yaml").read_text(encoding="utf-8")
    )
    assert kustomization["namespace"] == "infergate"
    for resource in kustomization["resources"]:
        assert (PROJECT_ROOT / resource).exists()

    for generator in kustomization["configMapGenerator"]:
        for file_entry in generator.get("files", []):
            _, relative_path = file_entry.split("=", 1)
            assert (PROJECT_ROOT / relative_path).exists()

    secret = kustomization["secretGenerator"][0]
    assert secret["name"] == "infergate-secrets"
    assert secret["literals"] == ["API_KEYS=sk-test:60,sk-admin:120"]


def test_kubectl_renders_the_complete_kustomization() -> None:
    if shutil.which("kubectl") is None:
        pytest.skip("kubectl is not installed")

    result = subprocess.run(
        ["kubectl", "kustomize", "."],
        cwd=PROJECT_ROOT,
        check=True,
        capture_output=True,
        text=True,
    )
    documents = [
        document
        for document in yaml.safe_load_all(result.stdout)
        if document is not None
    ]
    config_maps = {
        document["metadata"]["name"]: document
        for document in documents
        if document["kind"] == "ConfigMap"
    }
    assert config_maps["gateway-config"]["data"]["MOCK_BACKEND_URLS"] == (
        "http://mock-backend-1:8001,http://mock-backend-2:8001"
    )
    assert "prometheus-config" in config_maps
    assert "grafana-dashboards" in config_maps
    assert any(
        document["kind"] == "Secret"
        and document["metadata"]["name"] == "infergate-secrets"
        for document in documents
    )
