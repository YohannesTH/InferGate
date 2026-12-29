import asyncio
import json

import httpx
import pytest

from app.auth import APIKeyRateLimiter
from app.load_balancer import LeastInFlightLoadBalancer
from app.metrics import GatewayMetrics
from app.request_scheduler import RequestScheduler
from app.main import app as gateway_app
from app.mock_backend import app as mock_app

TEST_HEADERS = {"Authorization": "Bearer test-key"}


def post_to_gateway(
    payload: dict,
    backend_transport=None,
    healthy: bool = True,
    request_timeout: float = 1.0,
    max_in_flight: int = 100,
    max_queued: int = 100,
    hold_scheduler: bool = False,
    max_retries: int = 2,
) -> httpx.Response:
    async def send() -> httpx.Response:
        transport = backend_transport
        if transport is None:
            transport = httpx.ASGITransport(app=mock_app)

        async with httpx.AsyncClient(
            transport=transport,
            base_url="http://mock-backend",
        ) as backend_client:
            gateway_app.state.backend_client = backend_client
            balancer = LeastInFlightLoadBalancer(["http://mock-backend"])
            if not healthy:
                await balancer.set_health("http://mock-backend", False)
            gateway_app.state.load_balancer = balancer
            request_scheduler = RequestScheduler(
                max_in_flight=max_in_flight,
                max_queued=max_queued,
            )
            if hold_scheduler:
                await request_scheduler.acquire_slot()
            gateway_app.state.request_scheduler = request_scheduler
            gateway_app.state.request_timeout_seconds = request_timeout
            gateway_app.state.max_retries = max_retries
            gateway_app.state.api_key_rate_limiter = APIKeyRateLimiter(
                {"test-key": 1000}
            )
            gateway_app.state.metrics = GatewayMetrics()
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=gateway_app),
                base_url="http://gateway",
                headers=TEST_HEADERS,
            ) as gateway_client:
                try:
                    return await gateway_client.post(
                        "/v1/chat/completions",
                        json=payload,
                    )
                finally:
                    if hold_scheduler:
                        await request_scheduler.release_slot()

    return asyncio.run(send())


def test_chat_completion_forwards_to_mock_backend() -> None:
    response = post_to_gateway(
        {
            "model": "mock-model",
            "messages": [
                {"role": "system", "content": "You are helpful."},
                {"role": "user", "content": "Hello"},
            ],
        }
    )

    assert response.status_code == 200
    body = response.json()
    assert body["id"].startswith("chatcmpl-")
    assert body["object"] == "chat.completion"
    assert isinstance(body["created"], int)
    assert body["model"] == "mock-model"
    assert body["choices"] == [
        {
            "index": 0,
            "message": {
                "role": "assistant",
                "content": "Mock response to: Hello",
            },
            "finish_reason": "stop",
        }
    ]


def test_chat_completion_requires_at_least_one_message() -> None:
    response = post_to_gateway(
        {"model": "mock-model", "messages": []}
    )

    assert response.status_code == 422


def test_streaming_chat_completion_returns_sse() -> None:
    response = post_to_gateway(
        {
            "model": "mock-model",
            "messages": [{"role": "user", "content": "Hello"}],
            "stream": True,
        }
    )

    assert response.status_code == 200
    assert response.headers["content-type"].startswith("text/event-stream")
    events = [
        line[6:]
        for line in response.text.splitlines()
        if line.startswith("data: ")
    ]
    assert events[-1] == "[DONE]"

    chunks = [json.loads(event) for event in events[:-1]]
    assert len(chunks) > 1
    assert all(
        chunk["object"] == "chat.completion.chunk" for chunk in chunks
    )
    content = "".join(
        choice["delta"].get("content", "")
        for chunk in chunks
        for choice in chunk["choices"]
    )
    assert content == "Mock response to: Hello"
    assert chunks[0]["choices"][0]["delta"]["role"] == "assistant"
    assert chunks[-1]["choices"][0]["finish_reason"] == "stop"


def test_streaming_request_releases_in_flight_slot() -> None:
    response = post_to_gateway(
        {
            "model": "mock-model",
            "messages": [{"role": "user", "content": "Hello"}],
            "stream": True,
        }
    )

    assert response.status_code == 200
    balancer = gateway_app.state.load_balancer
    assert balancer._in_flight["http://mock-backend"] == 0


def test_backend_failure_returns_bad_gateway() -> None:
    def fail(request: httpx.Request) -> httpx.Response:
        raise httpx.ConnectError("Backend unavailable", request=request)

    for stream in (False, True):
        response = post_to_gateway(
            {
                "model": "mock-model",
                "messages": [{"role": "user", "content": "Hello"}],
                "stream": stream,
            },
            backend_transport=httpx.MockTransport(fail),
        )

        assert response.status_code == 502
        assert response.json() == {"detail": "Mock backend request failed."}


def test_gateway_distributes_requests_across_backends() -> None:
    def backend_response(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            json={
                "id": f"chatcmpl-{request.url.host}",
                "object": "chat.completion",
                "created": 1,
                "model": "mock-model",
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": request.url.host,
                        },
                        "finish_reason": "stop",
                    }
                ],
            },
        )

    async def send_two_requests() -> list[str]:
        balancer = LeastInFlightLoadBalancer(
            ["http://backend-a", "http://backend-b"]
        )
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(backend_response)
        ) as backend_client:
            gateway_app.state.backend_client = backend_client
            gateway_app.state.load_balancer = balancer
            gateway_app.state.request_scheduler = RequestScheduler(
                max_in_flight=100,
                max_queued=100,
            )
            gateway_app.state.request_timeout_seconds = 1.0
            gateway_app.state.max_retries = 2
            gateway_app.state.api_key_rate_limiter = APIKeyRateLimiter(
                {"test-key": 1000}
            )
            gateway_app.state.metrics = GatewayMetrics()
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=gateway_app),
                base_url="http://gateway",
                headers=TEST_HEADERS,
            ) as gateway_client:
                contents = []
                for _ in range(2):
                    response = await gateway_client.post(
                        "/v1/chat/completions",
                        json={
                            "model": "mock-model",
                            "messages": [
                                {"role": "user", "content": "Hello"}
                            ],
                        },
                    )
                    assert response.status_code == 200
                    contents.append(
                        response.json()["choices"][0]["message"]["content"]
                    )
                return contents

    assert asyncio.run(send_two_requests()) == ["backend-a", "backend-b"]


def test_no_healthy_backends_returns_service_unavailable() -> None:
    for stream in (False, True):
        response = post_to_gateway(
            {
                "model": "mock-model",
                "messages": [{"role": "user", "content": "Hello"}],
                "stream": stream,
            },
            healthy=False,
        )

        assert response.status_code == 503
        assert response.json() == {
            "detail": "No healthy backends available."
        }


def test_full_request_queue_returns_too_many_requests() -> None:
    for stream in (False, True):
        response = post_to_gateway(
            {
                "model": "mock-model",
                "messages": [{"role": "user", "content": "Hello"}],
                "stream": stream,
            },
            max_in_flight=1,
            max_queued=0,
            hold_scheduler=True,
        )

        assert response.status_code == 429
        assert response.json() == {"detail": "Too many requests."}


def test_queue_wait_timeout_returns_gateway_timeout() -> None:
    for stream in (False, True):
        response = post_to_gateway(
            {
                "model": "mock-model",
                "messages": [{"role": "user", "content": "Hello"}],
                "stream": stream,
            },
            request_timeout=0.01,
            max_in_flight=1,
            max_queued=1,
            hold_scheduler=True,
        )

        assert response.status_code == 504
        assert response.json() == {"detail": "Request timed out."}


def test_backend_timeout_returns_gateway_timeout() -> None:
    async def slow_response(request: httpx.Request) -> httpx.Response:
        await asyncio.sleep(0.1)
        return httpx.Response(
            200,
            json={
                "id": "chatcmpl-slow",
                "object": "chat.completion",
                "created": 1,
                "model": "mock-model",
                "choices": [
                    {
                        "index": 0,
                        "message": {
                            "role": "assistant",
                            "content": "Too late",
                        },
                        "finish_reason": "stop",
                    }
                ],
            },
        )

    for stream in (False, True):
        response = post_to_gateway(
            {
                "model": "mock-model",
                "messages": [{"role": "user", "content": "Hello"}],
                "stream": stream,
            },
            backend_transport=httpx.MockTransport(slow_response),
            request_timeout=0.01,
        )

        assert response.status_code == 504
        assert response.json() == {"detail": "Request timed out."}


def _completion_response(content: str) -> httpx.Response:
    return httpx.Response(
        200,
        json={
            "id": "chatcmpl-retry",
            "object": "chat.completion",
            "created": 1,
            "model": "mock-model",
            "choices": [
                {
                    "index": 0,
                    "message": {"role": "assistant", "content": content},
                    "finish_reason": "stop",
                }
            ],
        },
    )


def test_non_streaming_retries_transient_failure() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ConnectError("temporary failure", request=request)
        return _completion_response("recovered")

    response = post_to_gateway(
        {
            "model": "mock-model",
            "messages": [{"role": "user", "content": "Hello"}],
        },
        backend_transport=httpx.MockTransport(handler),
        max_retries=1,
    )

    assert response.status_code == 200
    assert response.json()["choices"][0]["message"]["content"] == "recovered"
    assert calls == 2


def test_retry_exhaustion_returns_bad_gateway() -> None:
    calls = 0

    def fail(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        raise httpx.ConnectError("unavailable", request=request)

    response = post_to_gateway(
        {
            "model": "mock-model",
            "messages": [{"role": "user", "content": "Hello"}],
        },
        backend_transport=httpx.MockTransport(fail),
        max_retries=2,
    )

    assert response.status_code == 502
    assert calls == 3


def test_streaming_retries_before_first_chunk() -> None:
    calls = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal calls
        calls += 1
        if calls == 1:
            raise httpx.ConnectError("temporary failure", request=request)
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content=b"data: [DONE]\n\n",
        )

    response = post_to_gateway(
        {
            "model": "mock-model",
            "messages": [{"role": "user", "content": "Hello"}],
            "stream": True,
        },
        backend_transport=httpx.MockTransport(handler),
        max_retries=1,
    )

    assert response.status_code == 200
    assert "data: [DONE]" in response.text
    assert calls == 2


def test_streaming_does_not_retry_after_first_chunk() -> None:
    async def scenario() -> int:
        calls = 0

        class FailingStream(httpx.AsyncByteStream):
            async def __aiter__(self):
                yield b'data: {"choices": []}\n\n'
                raise httpx.ReadError("stream failed")

            async def aclose(self) -> None:
                return None

        def handler(request: httpx.Request) -> httpx.Response:
            nonlocal calls
            calls += 1
            return httpx.Response(
                200,
                headers={"content-type": "text/event-stream"},
                stream=FailingStream(),
            )

        balancer = LeastInFlightLoadBalancer(["http://mock-backend"])
        async with httpx.AsyncClient(
            transport=httpx.MockTransport(handler)
        ) as backend_client:
            gateway_app.state.backend_client = backend_client
            gateway_app.state.load_balancer = balancer
            gateway_app.state.request_scheduler = RequestScheduler(
                max_in_flight=100,
                max_queued=100,
            )
            gateway_app.state.request_timeout_seconds = 1.0
            gateway_app.state.max_retries = 3
            gateway_app.state.api_key_rate_limiter = APIKeyRateLimiter(
                {"test-key": 1000}
            )
            gateway_app.state.metrics = GatewayMetrics()
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=gateway_app),
                base_url="http://gateway",
                headers=TEST_HEADERS,
            ) as gateway_client:
                with pytest.raises(httpx.ReadError, match="stream failed"):
                    async with gateway_client.stream(
                        "POST",
                        "/v1/chat/completions",
                        json={
                            "model": "mock-model",
                            "messages": [
                                {"role": "user", "content": "Hello"}
                            ],
                            "stream": True,
                        },
                    ) as response:
                        async for _ in response.aiter_bytes():
                            pass
        return calls

    assert asyncio.run(scenario()) == 1
