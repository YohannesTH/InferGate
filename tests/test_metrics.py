import asyncio
import json
from pathlib import Path

import httpx

from app.auth import APIKeyRateLimiter
from app.load_balancer import LeastInFlightLoadBalancer
from app.main import app as gateway_app
from app.metrics import GatewayMetrics
from app.mock_backend import app as mock_app
from app.request_scheduler import RequestScheduler


def _metric_value(text: str, name: str, labels: str = "") -> float:
    prefix = f"{name}{labels}"
    for line in text.splitlines():
        if line.startswith(prefix) and line[len(prefix) :].startswith(" "):
            return float(line.rsplit(" ", 1)[1])
    raise AssertionError(f"Metric {prefix} not found in:\n{text}")


def test_metrics_endpoint_reports_scheduler_and_replica_health() -> None:
    async def scenario() -> str:
        scheduler = RequestScheduler(max_in_flight=1, max_queued=1)
        balancer = LeastInFlightLoadBalancer(
            ["http://backend-a", "http://backend-b"]
        )
        await balancer.set_health("http://backend-b", False)
        gateway_app.state.metrics = GatewayMetrics()
        gateway_app.state.request_scheduler = scheduler
        gateway_app.state.load_balancer = balancer

        await scheduler.acquire_slot()
        waiter = asyncio.create_task(scheduler.acquire_slot(timeout=1))
        await asyncio.sleep(0.01)
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=gateway_app),
                base_url="http://gateway",
            ) as client:
                response = await client.get("/metrics")
            assert response.status_code == 200
            text = response.text
            assert _metric_value(text, "infergate_active_requests") == 1
            assert _metric_value(text, "infergate_queued_requests") == 1
            assert _metric_value(
                text, "infergate_replica_healthy", '{replica="0"}'
            ) == 1
            assert _metric_value(
                text, "infergate_replica_healthy", '{replica="1"}'
            ) == 0
            return text
        finally:
            await scheduler.release_slot()
            await waiter
            await scheduler.release_slot()

    asyncio.run(scenario())


def test_chat_requests_are_recorded_for_prometheus() -> None:
    async def scenario() -> str:
        metrics = GatewayMetrics()
        balancer = LeastInFlightLoadBalancer(["http://mock-backend"])
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=mock_app),
            base_url="http://mock-backend",
        ) as backend_client:
            gateway_app.state.backend_client = backend_client
            gateway_app.state.load_balancer = balancer
            gateway_app.state.request_scheduler = RequestScheduler(
                max_in_flight=100,
                max_queued=100,
            )
            gateway_app.state.request_timeout_seconds = 1.0
            gateway_app.state.max_retries = 0
            gateway_app.state.api_key_rate_limiter = APIKeyRateLimiter(
                {"test-key": 10}
            )
            gateway_app.state.metrics = metrics
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=gateway_app),
                base_url="http://gateway",
            ) as client:
                response = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": "mock-model",
                        "messages": [
                            {"role": "user", "content": "Hello"}
                        ],
                    },
                    headers={"Authorization": "Bearer test-key"},
                )
                assert response.status_code == 200
                metrics_response = await client.get("/metrics")

        assert metrics_response.status_code == 200
        text = metrics_response.text
        assert "infergate_http_requests_total" in text
        assert 'status="200"' in text
        assert "infergate_http_request_duration_seconds_count" in text
        return text

    asyncio.run(scenario())


def test_grafana_dashboard_and_prometheus_config_are_valid() -> None:
    project_root = Path(__file__).parents[1]
    dashboard = json.loads(
        (project_root / "grafana/dashboards/infergate.json").read_text(
            encoding="utf-8"
        )
    )
    assert dashboard["title"] == "InferGate Overview"
    assert len(dashboard["panels"]) == 6
    expressions = [
        target["expr"]
        for panel in dashboard["panels"]
        for target in panel["targets"]
    ]
    assert any("infergate_http_requests_total" in expr for expr in expressions)
    assert any("infergate_replica_healthy" in expr for expr in expressions)

    prometheus_config = (
        project_root / "prometheus/prometheus.yml"
    ).read_text(encoding="utf-8")
    assert "scrape_configs:" in prometheus_config
    assert "gateway:8000" in prometheus_config
