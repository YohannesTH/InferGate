import asyncio
from collections.abc import Sequence

import httpx

from .load_balancer import LeastInFlightLoadBalancer


class BackendHealthChecker:
    def __init__(
        self,
        backend_urls: Sequence[str],
        client: httpx.AsyncClient,
        balancer: LeastInFlightLoadBalancer,
        interval_seconds: float = 2.0,
        timeout_seconds: float = 1.0,
    ) -> None:
        if not backend_urls:
            raise ValueError("At least one backend URL is required.")
        if interval_seconds <= 0:
            raise ValueError("Health check interval must be positive.")
        if timeout_seconds <= 0:
            raise ValueError("Health check timeout must be positive.")

        self._backend_urls = tuple(backend_urls)
        self._client = client
        self._balancer = balancer
        self._interval_seconds = interval_seconds
        self._timeout_seconds = timeout_seconds

    async def check_once(self) -> None:
        results = await asyncio.gather(
            *(self._check_backend(url) for url in self._backend_urls)
        )
        for backend_url, healthy in zip(self._backend_urls, results):
            await self._balancer.set_health(backend_url, healthy)

    async def _check_backend(self, backend_url: str) -> bool:
        try:
            response = await self._client.get(
                f"{backend_url.rstrip('/')}/health",
                timeout=self._timeout_seconds,
            )
        except httpx.HTTPError:
            return False
        return response.status_code == 200

    async def run(self) -> None:
        while True:
            await asyncio.sleep(self._interval_seconds)
            await self.check_once()
