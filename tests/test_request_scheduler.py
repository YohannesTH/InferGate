import asyncio

import pytest

from app.request_scheduler import (
    OverloadedError,
    RequestScheduler,
    RequestTimeoutError,
)


def test_queue_full_and_waiter_handoff() -> None:
    async def scenario() -> None:
        scheduler = RequestScheduler(max_in_flight=1, max_queued=1)
        await scheduler.acquire_slot()
        waiter = asyncio.create_task(scheduler.acquire_slot(timeout=1))
        await asyncio.sleep(0.01)

        with pytest.raises(OverloadedError):
            await scheduler.acquire_slot(timeout=0.01)

        await scheduler.release_slot()
        await waiter
        await scheduler.release_slot()

    asyncio.run(scenario())


def test_wait_timeout_removes_waiter() -> None:
    async def scenario() -> None:
        scheduler = RequestScheduler(max_in_flight=1, max_queued=1)
        await scheduler.acquire_slot()

        with pytest.raises(RequestTimeoutError):
            await scheduler.acquire_slot(timeout=0.01)

        await scheduler.release_slot()
        await scheduler.acquire_slot(timeout=0.1)
        await scheduler.release_slot()

    asyncio.run(scenario())


def test_cancellation_removes_waiter() -> None:
    async def scenario() -> None:
        scheduler = RequestScheduler(max_in_flight=1, max_queued=1)
        await scheduler.acquire_slot()
        waiter = asyncio.create_task(scheduler.acquire_slot(timeout=1))
        await asyncio.sleep(0.01)
        waiter.cancel()
        with pytest.raises(asyncio.CancelledError):
            await waiter

        await scheduler.release_slot()
        await scheduler.acquire_slot(timeout=0.1)
        await scheduler.release_slot()

    asyncio.run(scenario())
