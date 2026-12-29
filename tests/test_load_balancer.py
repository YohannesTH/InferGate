import asyncio

import pytest

from app.load_balancer import (
    LeastInFlightLoadBalancer,
    NoHealthyBackendsError,
)


def test_idle_replicas_are_distributed_round_robin() -> None:
    async def scenario() -> list[str]:
        balancer = LeastInFlightLoadBalancer(
            ["http://backend-a", "http://backend-b"]
        )
        selected = []
        for _ in range(4):
            async with balancer.acquire() as backend_url:
                selected.append(backend_url)
        return selected

    assert asyncio.run(scenario()) == [
        "http://backend-a",
        "http://backend-b",
        "http://backend-a",
        "http://backend-b",
    ]


def test_busy_replica_is_avoided_until_request_finishes() -> None:
    async def scenario() -> list[str]:
        balancer = LeastInFlightLoadBalancer(
            ["http://backend-a", "http://backend-b"]
        )
        selected = []
        async with balancer.acquire() as first:
            selected.append(first)
            async with balancer.acquire() as second:
                selected.append(second)
            async with balancer.acquire() as third:
                selected.append(third)
        return selected

    assert asyncio.run(scenario()) == [
        "http://backend-a",
        "http://backend-b",
        "http://backend-b",
    ]


def test_failed_request_releases_its_in_flight_slot() -> None:
    async def scenario() -> list[str]:
        balancer = LeastInFlightLoadBalancer(
            ["http://backend-a", "http://backend-b"]
        )
        selected = []

        with pytest.raises(RuntimeError, match="request failed"):
            async with balancer.acquire() as backend_url:
                selected.append(backend_url)
                raise RuntimeError("request failed")

        async with balancer.acquire() as backend_url:
            selected.append(backend_url)
        async with balancer.acquire() as backend_url:
            selected.append(backend_url)
        return selected

    assert asyncio.run(scenario()) == [
        "http://backend-a",
        "http://backend-b",
        "http://backend-a",
    ]


def test_unhealthy_replica_is_removed_and_restored() -> None:
    async def scenario() -> list[str]:
        balancer = LeastInFlightLoadBalancer(
            ["http://backend-a", "http://backend-b"]
        )
        await balancer.set_health("http://backend-a", False)
        selected = []

        for _ in range(2):
            async with balancer.acquire() as backend_url:
                selected.append(backend_url)

        await balancer.set_health("http://backend-a", True)
        async with balancer.acquire() as backend_url:
            selected.append(backend_url)
        return selected

    assert asyncio.run(scenario()) == [
        "http://backend-b",
        "http://backend-b",
        "http://backend-a",
    ]


def test_no_healthy_replicas_raises() -> None:
    async def scenario() -> None:
        balancer = LeastInFlightLoadBalancer(
            ["http://backend-a", "http://backend-b"]
        )
        await balancer.set_health("http://backend-a", False)
        await balancer.set_health("http://backend-b", False)

        with pytest.raises(NoHealthyBackendsError):
            async with balancer.acquire():
                pass

    asyncio.run(scenario())


def test_at_least_one_backend_is_required() -> None:
    with pytest.raises(ValueError, match="At least one backend"):
        LeastInFlightLoadBalancer([])
