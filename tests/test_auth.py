import asyncio
from collections.abc import Callable

import httpx
import pytest

from app.auth import APIKeyRateLimiter, parse_api_key_limits
from app.load_balancer import LeastInFlightLoadBalancer
from app.metrics import GatewayMetrics
from app.main import app as gateway_app
from app.mock_backend import app as mock_app
from app.request_scheduler import RequestScheduler


async def run_gateway_requests(
    limits: dict[str, int],
    authorizations: list[str | None],
    clock: Callable[[], float] | None = None,
) -> list[httpx.Response]:
    if clock is None:
        limiter = APIKeyRateLimiter(limits)
    else:
        limiter = APIKeyRateLimiter(limits, clock=clock)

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
        gateway_app.state.api_key_rate_limiter = limiter
        gateway_app.state.metrics = GatewayMetrics()
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=gateway_app),
            base_url="http://gateway",
        ) as gateway_client:
            responses = []
            for authorization in authorizations:
                headers = (
                    {}
                    if authorization is None
                    else {"Authorization": authorization}
                )
                responses.append(
                    await gateway_client.post(
                        "/v1/chat/completions",
                        json={
                            "model": "mock-model",
                            "messages": [
                                {"role": "user", "content": "Hello"}
                            ],
                        },
                        headers=headers,
                    )
                )
            return responses


def test_parse_api_key_limits() -> None:
    assert parse_api_key_limits("sk-a:10, sk-b:20") == {
        "sk-a": 10,
        "sk-b": 20,
    }
    with pytest.raises(ValueError):
        parse_api_key_limits("missing-limit")
    with pytest.raises(ValueError):
        parse_api_key_limits("key:0")
    with pytest.raises(ValueError):
        parse_api_key_limits("")


def test_missing_and_invalid_authorization_return_401() -> None:
    responses = asyncio.run(
        run_gateway_requests(
            {"test-key": 10},
            [None, "Bearer wrong", "Basic test-key", "Bearer "],
        )
    )

    assert [response.status_code for response in responses] == [401] * 4
    assert all(
        response.headers["www-authenticate"] == "Bearer"
        for response in responses
    )


def test_rate_limits_are_independent_per_key() -> None:
    responses = asyncio.run(
        run_gateway_requests(
            {"key-a": 1, "key-b": 2},
            [
                "Bearer key-a",
                "Bearer key-a",
                "Bearer key-b",
                "Bearer key-b",
                "Bearer key-b",
            ],
        )
    )

    assert [response.status_code for response in responses] == [
        200,
        429,
        200,
        200,
        429,
    ]
    assert responses[1].json() == {"detail": "Rate limit exceeded."}


def test_rate_limit_window_resets() -> None:
    async def scenario() -> None:
        now = [0.0]
        limiter = APIKeyRateLimiter(
            {"key": 1},
            window_seconds=60,
            clock=lambda: now[0],
        )

        assert await limiter.consume("key") is True
        assert await limiter.consume("key") is False
        now[0] = 61.0
        assert await limiter.consume("key") is True

    asyncio.run(scenario())
