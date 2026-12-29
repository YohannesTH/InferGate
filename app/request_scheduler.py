import asyncio
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager


class OverloadedError(RuntimeError):
    """Raised when the bounded waiting queue is full."""


class RequestTimeoutError(TimeoutError):
    """Raised when a request exceeds its deadline."""


class RequestScheduler:
    """Limit active requests and bound the FIFO waiting queue."""

    def __init__(self, max_in_flight: int, max_queued: int) -> None:
        if max_in_flight <= 0:
            raise ValueError("max_in_flight must be positive.")
        if max_queued < 0:
            raise ValueError("max_queued cannot be negative.")

        self._max_in_flight = max_in_flight
        self._max_queued = max_queued
        self._in_flight = 0
        self._waiters: deque[asyncio.Future[None]] = deque()
        self._lock = asyncio.Lock()

    def _assign_waiters_locked(self) -> None:
        while self._waiters and self._in_flight < self._max_in_flight:
            waiter = self._waiters.popleft()
            if waiter.done():
                continue
            self._in_flight += 1
            waiter.set_result(None)

    def _release_locked(self) -> None:
        if self._in_flight <= 0:
            raise RuntimeError("No in-flight request slot to release.")
        self._in_flight -= 1
        self._assign_waiters_locked()

    def _remove_waiter_locked(
        self, waiter: asyncio.Future[None]
    ) -> None:
        try:
            self._waiters.remove(waiter)
        except ValueError:
            # The waiter was granted a slot and removed from the queue.
            self._release_locked()
        else:
            if waiter.done() and not waiter.cancelled():
                # Defensive handling for a grant that raced with cleanup.
                self._release_locked()
            else:
                self._assign_waiters_locked()

    async def acquire_slot(self, timeout: float | None = None) -> None:
        if timeout is not None and timeout <= 0:
            raise ValueError("Timeout must be positive.")

        async with self._lock:
            self._assign_waiters_locked()
            if not self._waiters and self._in_flight < self._max_in_flight:
                self._in_flight += 1
                return
            if len(self._waiters) >= self._max_queued:
                raise OverloadedError("Request queue is full.")

            waiter = asyncio.get_running_loop().create_future()
            self._waiters.append(waiter)

        try:
            if timeout is None:
                await asyncio.shield(waiter)
            else:
                await asyncio.wait_for(asyncio.shield(waiter), timeout)
        except asyncio.TimeoutError as exc:
            async with self._lock:
                self._remove_waiter_locked(waiter)
            raise RequestTimeoutError(
                "Request timed out while waiting for capacity."
            ) from exc
        except asyncio.CancelledError:
            async with self._lock:
                self._remove_waiter_locked(waiter)
            raise

    async def stats(self) -> tuple[int, int]:
        async with self._lock:
            return self._in_flight, len(self._waiters)

    async def release_slot(self) -> None:
        async with self._lock:
            self._release_locked()

    @asynccontextmanager
    async def acquire(
        self, timeout: float | None = None
    ) -> AsyncIterator[None]:
        await self.acquire_slot(timeout=timeout)
        try:
            yield
        finally:
            await self.release_slot()
