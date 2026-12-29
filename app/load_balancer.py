import asyncio
from collections.abc import AsyncIterator, Sequence
from contextlib import asynccontextmanager


class NoHealthyBackendsError(RuntimeError):
    """Raised when no healthy replica can accept a request."""


class LeastInFlightLoadBalancer:
    """Select a healthy replica with the fewest active requests."""

    def __init__(self, backend_urls: Sequence[str]) -> None:
        if not backend_urls:
            raise ValueError("At least one backend URL is required.")
        if len(set(backend_urls)) != len(backend_urls):
            raise ValueError("Backend URLs must be unique.")

        self._backend_urls = tuple(backend_urls)
        self._in_flight = {url: 0 for url in self._backend_urls}
        self._healthy = {url: True for url in self._backend_urls}
        self._lock = asyncio.Lock()
        self._round_robin_index = 0

    async def set_health(self, backend_url: str, healthy: bool) -> None:
        async with self._lock:
            if backend_url not in self._in_flight:
                raise ValueError(f"Unknown backend URL: {backend_url}")
            self._healthy[backend_url] = healthy

    async def health_status(self) -> dict[str, bool]:
        async with self._lock:
            return dict(self._healthy)

    async def acquire_slot(self) -> str:
        async with self._lock:
            healthy_urls = [
                url for url in self._backend_urls if self._healthy[url]
            ]
            if not healthy_urls:
                raise NoHealthyBackendsError(
                    "No healthy backend replicas are available."
                )

            fewest_in_flight = min(
                self._in_flight[url] for url in healthy_urls
            )
            candidates = [
                url
                for url in healthy_urls
                if self._in_flight[url] == fewest_in_flight
            ]
            backend_url = candidates[
                self._round_robin_index % len(candidates)
            ]
            self._round_robin_index += 1
            self._in_flight[backend_url] += 1
            return backend_url

    async def release_slot(self, backend_url: str) -> None:
        async with self._lock:
            self._in_flight[backend_url] -= 1

    @asynccontextmanager
    async def acquire(self) -> AsyncIterator[str]:
        backend_url = await self.acquire_slot()
        try:
            yield backend_url
        finally:
            await self.release_slot(backend_url)
