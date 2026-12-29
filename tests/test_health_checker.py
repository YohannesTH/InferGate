import asyncio

import httpx

from app.health_checker import BackendHealthChecker
from app.load_balancer import LeastInFlightLoadBalancer


def test_health_checker_removes_and_restores_replicas() -> None:
    async def scenario() -> list[str]:
        states = {"backend-a": False, "backend-b": True}

        def health_response(request: httpx.Request) -> httpx.Response:
            if not states[request.url.host]:
                raise httpx.ConnectError("Backend unavailable", request=request)
            return httpx.Response(200, json={"status": "ok"})

        backend_urls = ["http://backend-a", "http://backend-b"]
        balancer = LeastInFlightLoadBalancer(backend_urls)
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(health_response)
        ) as client:
            checker = BackendHealthChecker(
                backend_urls=backend_urls,
                client=client,
                balancer=balancer,
                interval_seconds=0.01,
                timeout_seconds=0.1,
            )

            await checker.check_once()
            selected = []
            async with balancer.acquire() as backend_url:
                selected.append(backend_url)

            states["backend-a"] = True
            states["backend-b"] = False
            await checker.check_once()
            async with balancer.acquire() as backend_url:
                selected.append(backend_url)
            return selected

    assert asyncio.run(scenario()) == [
        "http://backend-b",
        "http://backend-a",
    ]
