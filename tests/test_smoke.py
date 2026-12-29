import asyncio

import httpx

from app.auth import APIKeyRateLimiter
from app.load_balancer import LeastInFlightLoadBalancer
from app.main import app as gateway_app
from app.metrics import GatewayMetrics
from app.mock_backend import app as mock_app
from app.request_scheduler import RequestScheduler


def test_authenticated_streaming_and_metrics_smoke() -> None:
    async def scenario() -> None:
        balancer = LeastInFlightLoadBalancer(["http://mock-backend"])
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=mock_app),
            base_url="http://mock-backend",
        ) as backend_client:
            gateway_app.state.backend_client = backend_client
            gateway_app.state.load_balancer = balancer
            gateway_app.state.request_scheduler = RequestScheduler(
                max_in_flight=10,
                max_queued=10,
            )
            gateway_app.state.request_timeout_seconds = 2.0
            gateway_app.state.max_retries = 0
            gateway_app.state.api_key_rate_limiter = APIKeyRateLimiter(
                {"smoke-key": 10}
            )
            gateway_app.state.metrics = GatewayMetrics()

            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=gateway_app),
                base_url="http://gateway",
            ) as client:
                payload = {
                    "model": "mock-model",
                    "messages": [{"role": "user", "content": "Smoke test"}],
                    "stream": True,
                }
                unauthorized = await client.post(
                    "/v1/chat/completions",
                    json=payload,
                )
                assert unauthorized.status_code == 401

                response = await client.post(
                    "/v1/chat/completions",
                    headers={"Authorization": "Bearer smoke-key"},
                    json=payload,
                )
                assert response.status_code == 200
                assert response.headers["content-type"].startswith(
                    "text/event-stream"
                )
                assert "data: [DONE]" in response.text

                metrics_response = await client.get("/metrics")
                assert metrics_response.status_code == 200
                metrics_text = metrics_response.text
                assert "infergate_http_requests_total" in metrics_text
                assert 'status="401"' in metrics_text
                assert 'status="200"' in metrics_text
                assert 'infergate_replica_healthy{replica="0"}' in metrics_text

    asyncio.run(scenario())
