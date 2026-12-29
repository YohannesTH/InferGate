from pathlib import Path

import yaml

PROJECT_ROOT = Path(__file__).parents[1]


def test_compose_defines_the_full_local_stack() -> None:
    compose = yaml.safe_load(
        (PROJECT_ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    )
    services = compose["services"]
    assert {
        "gateway",
        "mock-backend-1",
        "mock-backend-2",
        "prometheus",
        "grafana",
    } <= set(services)

    gateway = services["gateway"]
    assert gateway["environment"]["MOCK_BACKEND_URLS"] == (
        "http://mock-backend-1:8001,http://mock-backend-2:8001"
    )
    assert "API_KEYS" in gateway["environment"]
    assert gateway["depends_on"]["mock-backend-1"]["condition"] == (
        "service_healthy"
    )
    assert gateway["depends_on"]["mock-backend-2"]["condition"] == (
        "service_healthy"
    )
    assert "18000:8000" in gateway["ports"]

    prometheus = services["prometheus"]
    assert "./prometheus/prometheus.yml:/etc/prometheus/prometheus.yml:ro" in (
        prometheus["volumes"]
    )
    assert "9090:9090" in prometheus["ports"]

    grafana = services["grafana"]
    assert "./grafana/dashboards:/var/lib/grafana/dashboards:ro" in (
        grafana["volumes"]
    )
    assert "3000:3000" in grafana["ports"]


def test_monitoring_configuration_uses_compose_dns_names() -> None:
    prometheus = yaml.safe_load(
        (PROJECT_ROOT / "prometheus/prometheus.yml").read_text(
            encoding="utf-8"
        )
    )
    targets = [
        target
        for scrape in prometheus["scrape_configs"]
        for static in scrape["static_configs"]
        for target in static["targets"]
    ]
    assert "gateway:8000" in targets

    datasource = yaml.safe_load(
        (
            PROJECT_ROOT
            / "grafana/provisioning/datasources/prometheus.yml"
        ).read_text(encoding="utf-8")
    )
    assert datasource["datasources"][0]["url"] == "http://prometheus:9090"

    dashboard_provider = yaml.safe_load(
        (
            PROJECT_ROOT
            / "grafana/provisioning/dashboards/dashboard.yml"
        ).read_text(encoding="utf-8")
    )
    assert dashboard_provider["providers"][0]["options"]["path"] == (
        "/var/lib/grafana/dashboards"
    )


def test_dockerfile_uses_python_311() -> None:
    dockerfile = (PROJECT_ROOT / "Dockerfile").read_text(encoding="utf-8")
    assert dockerfile.startswith("FROM python:3.11-slim")
    assert "pip install --no-cache-dir ." in dockerfile
