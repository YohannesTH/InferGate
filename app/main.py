import asyncio
import os
import time
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager, suppress

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request, Response, status
from fastapi.responses import StreamingResponse
from prometheus_client import CONTENT_TYPE_LATEST
from pydantic import ValidationError
from starlette.background import BackgroundTask

from .auth import APIKeyRateLimiter, authenticate_request, parse_api_key_limits
from .health_checker import BackendHealthChecker
from .load_balancer import LeastInFlightLoadBalancer, NoHealthyBackendsError
from .metrics import GatewayMetrics
from .request_scheduler import (
    OverloadedError,
    RequestScheduler,
    RequestTimeoutError,
)
from .schemas import ChatCompletionRequest, ChatCompletionResponse

DEFAULT_MOCK_BACKEND_URL = "http://127.0.0.1:8001"
RETRYABLE_BACKEND_STATUSES = frozenset({500, 502, 503, 504})


def get_backend_urls() -> list[str]:
    raw_urls = os.getenv("MOCK_BACKEND_URLS")
    if raw_urls is None:
        raw_urls = os.getenv("MOCK_BACKEND_URL", DEFAULT_MOCK_BACKEND_URL)

    urls = [
        url.strip().rstrip("/")
        for url in raw_urls.split(",")
        if url.strip()
    ]
    if not urls:
        raise ValueError("At least one backend URL must be configured.")
    return urls


def _remaining_timeout(deadline: float) -> float:
    remaining = deadline - asyncio.get_running_loop().time()
    if remaining <= 0:
        raise RequestTimeoutError("Request timed out.")
    return remaining


@asynccontextmanager
async def lifespan(app: FastAPI) -> AsyncIterator[None]:
    backend_urls = get_backend_urls()
    balancer = LeastInFlightLoadBalancer(backend_urls)
    raw_api_keys = os.getenv("API_KEYS")
    if raw_api_keys is None:
        raise RuntimeError(
            "API_KEYS must contain key:requests_per_minute entries."
        )
    api_key_rate_limiter = APIKeyRateLimiter(
        parse_api_key_limits(raw_api_keys)
    )
    request_timeout = float(os.getenv("REQUEST_TIMEOUT_SECONDS", "30.0"))
    if request_timeout <= 0:
        raise ValueError("REQUEST_TIMEOUT_SECONDS must be positive.")
    max_retries = int(os.getenv("MAX_RETRIES", "2"))
    if max_retries < 0:
        raise ValueError("MAX_RETRIES cannot be negative.")
    scheduler = RequestScheduler(
        max_in_flight=int(os.getenv("MAX_IN_FLIGHT_REQUESTS", "100")),
        max_queued=int(os.getenv("MAX_QUEUED_REQUESTS", "100")),
    )

    async with httpx.AsyncClient(timeout=None) as client:
        health_checker = BackendHealthChecker(
            backend_urls=backend_urls,
            client=client,
            balancer=balancer,
            interval_seconds=float(
                os.getenv("HEALTH_CHECK_INTERVAL_SECONDS", "2.0")
            ),
            timeout_seconds=float(
                os.getenv("HEALTH_CHECK_TIMEOUT_SECONDS", "1.0")
            ),
        )
        app.state.backend_client = client
        app.state.load_balancer = balancer
        app.state.health_checker = health_checker
        app.state.request_scheduler = scheduler
        app.state.request_timeout_seconds = request_timeout
        app.state.max_retries = max_retries
        app.state.api_key_rate_limiter = api_key_rate_limiter
        app.state.metrics = GatewayMetrics()

        await health_checker.check_once()
        health_task = asyncio.create_task(health_checker.run())
        try:
            yield
        finally:
            health_task.cancel()
            with suppress(asyncio.CancelledError):
                await health_task


async def _non_stream_chat_completion(
    http_request: Request,
    payload: ChatCompletionRequest,
    deadline: float,
) -> ChatCompletionResponse:
    scheduler = http_request.app.state.request_scheduler
    balancer = http_request.app.state.load_balancer
    client = http_request.app.state.backend_client
    max_retries = http_request.app.state.max_retries

    await scheduler.acquire_slot(timeout=_remaining_timeout(deadline))
    try:
        retries_used = 0
        while True:
            _remaining_timeout(deadline)
            try:
                async with balancer.acquire() as backend_url:
                    response = await asyncio.wait_for(
                        client.post(
                            f"{backend_url.rstrip('/')}/v1/chat/completions",
                            json=payload.model_dump(mode="json"),
                        ),
                        timeout=_remaining_timeout(deadline),
                    )
                    if response.status_code in RETRYABLE_BACKEND_STATUSES:
                        if retries_used >= max_retries:
                            raise HTTPException(
                                status_code=status.HTTP_502_BAD_GATEWAY,
                                detail="Mock backend request failed.",
                            )
                        retries_used += 1
                        continue
                    response.raise_for_status()

                    try:
                        return ChatCompletionResponse.model_validate(
                            response.json()
                        )
                    except (ValueError, ValidationError) as exc:
                        raise HTTPException(
                            status_code=status.HTTP_502_BAD_GATEWAY,
                            detail="Mock backend returned an invalid response.",
                        ) from exc
            except httpx.TransportError as exc:
                if retries_used >= max_retries:
                    if isinstance(exc, httpx.TimeoutException):
                        raise RequestTimeoutError("Request timed out.") from exc
                    raise HTTPException(
                        status_code=status.HTTP_502_BAD_GATEWAY,
                        detail="Mock backend request failed.",
                    ) from exc
                retries_used += 1
            except httpx.HTTPError as exc:
                raise HTTPException(
                    status_code=status.HTTP_502_BAD_GATEWAY,
                    detail="Mock backend request failed.",
                ) from exc
    finally:
        await scheduler.release_slot()


async def _stream_chat_completion(
    http_request: Request,
    payload: ChatCompletionRequest,
    deadline: float,
) -> StreamingResponse:
    scheduler = http_request.app.state.request_scheduler
    balancer = http_request.app.state.load_balancer
    client = http_request.app.state.backend_client
    max_retries = http_request.app.state.max_retries

    await scheduler.acquire_slot(timeout=_remaining_timeout(deadline))

    backend_url: str | None = None
    backend_response: httpx.Response | None = None
    chunk_iterator: AsyncIterator[bytes] | None = None
    first_chunk: bytes | None = None
    scheduler_released = False

    async def close_attempt() -> None:
        nonlocal backend_url, backend_response, chunk_iterator
        try:
            if backend_response is not None:
                with suppress(httpx.HTTPError):
                    await backend_response.aclose()
        finally:
            backend_response = None
            chunk_iterator = None
            if backend_url is not None:
                url = backend_url
                backend_url = None
                await balancer.release_slot(url)

    async def cleanup() -> None:
        nonlocal scheduler_released
        if scheduler_released:
            return
        scheduler_released = True
        try:
            await close_attempt()
        finally:
            await scheduler.release_slot()

    try:
        retries_used = 0
        while True:
            _remaining_timeout(deadline)
            backend_url = await balancer.acquire_slot()
            try:
                backend_request = client.build_request(
                    "POST",
                    f"{backend_url.rstrip('/')}/v1/chat/completions",
                    json=payload.model_dump(mode="json"),
                    headers={"Accept": "text/event-stream"},
                )
                backend_response = await asyncio.wait_for(
                    client.send(backend_request, stream=True),
                    timeout=_remaining_timeout(deadline),
                )
                if backend_response.status_code != 200:
                    status_code = backend_response.status_code
                    await close_attempt()
                    if (
                        status_code in RETRYABLE_BACKEND_STATUSES
                        and retries_used < max_retries
                    ):
                        retries_used += 1
                        continue
                    raise HTTPException(
                        status_code=status.HTTP_502_BAD_GATEWAY,
                        detail="Mock backend request failed.",
                    )

                chunk_iterator = backend_response.aiter_bytes()
                first_chunk = await asyncio.wait_for(
                    chunk_iterator.__anext__(),
                    timeout=_remaining_timeout(deadline),
                )
                # Retries end here: this chunk is buffered for delivery, and
                # no retry is attempted after the response starts streaming.
                break
            except httpx.TransportError as exc:
                await close_attempt()
                if retries_used >= max_retries:
                    if isinstance(exc, httpx.TimeoutException):
                        raise RequestTimeoutError("Request timed out.") from exc
                    raise HTTPException(
                        status_code=status.HTTP_502_BAD_GATEWAY,
                        detail="Mock backend request failed.",
                    ) from exc
                retries_used += 1
                continue
            except httpx.HTTPError as exc:
                await close_attempt()
                raise HTTPException(
                    status_code=status.HTTP_502_BAD_GATEWAY,
                    detail="Mock backend request failed.",
                ) from exc
            except StopAsyncIteration:
                await close_attempt()
                if retries_used >= max_retries:
                    raise HTTPException(
                        status_code=status.HTTP_502_BAD_GATEWAY,
                        detail="Mock backend request failed.",
                    )
                retries_used += 1
                continue
            except BaseException:
                await close_attempt()
                raise
    except BaseException:
        await cleanup()
        raise

    assert backend_response is not None
    assert chunk_iterator is not None
    assert first_chunk is not None

    async def generate() -> AsyncIterator[bytes]:
        try:
            yield first_chunk
            async for chunk in chunk_iterator:
                yield chunk
        finally:
            await cleanup()

    try:
        return StreamingResponse(
            generate(),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache"},
            background=BackgroundTask(cleanup),
        )
    except BaseException:
        await cleanup()
        raise


app = FastAPI(title="InferGate", version="0.1.0", lifespan=lifespan)


@app.middleware("http")
async def observe_chat_requests(request: Request, call_next):
    if request.url.path != "/v1/chat/completions":
        return await call_next(request)

    started = time.perf_counter()
    status_code = 500
    try:
        response = await call_next(request)
        status_code = response.status_code
        return response
    finally:
        duration = time.perf_counter() - started
        metrics = request.app.state.metrics
        metrics.requests_total.labels(
            method="POST",
            route="chat_completions",
            status=str(status_code),
        ).inc()
        metrics.request_duration.labels(
            method="POST", route="chat_completions"
        ).observe(duration)


@app.get("/metrics", include_in_schema=False)
async def prometheus_metrics(request: Request) -> Response:
    metrics = request.app.state.metrics
    active, queued = await request.app.state.request_scheduler.stats()
    metrics.active_requests.set(active)
    metrics.queued_requests.set(queued)

    health = await request.app.state.load_balancer.health_status()
    for index, healthy in enumerate(health.values()):
        metrics.replica_healthy.labels(replica=str(index)).set(
            1 if healthy else 0
        )

    return Response(metrics.render(), media_type=CONTENT_TYPE_LATEST)


@app.post("/v1/chat/completions", response_model=ChatCompletionResponse)
async def create_chat_completion(
    http_request: Request,
    payload: ChatCompletionRequest,
    _api_key: str = Depends(authenticate_request),
) -> ChatCompletionResponse | StreamingResponse:
    request_timeout = http_request.app.state.request_timeout_seconds
    deadline = asyncio.get_running_loop().time() + request_timeout

    try:
        if payload.stream:
            return await _stream_chat_completion(
                http_request, payload, deadline
            )
        return await _non_stream_chat_completion(
            http_request, payload, deadline
        )
    except OverloadedError as exc:
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Too many requests.",
        ) from exc
    except (RequestTimeoutError, asyncio.TimeoutError) as exc:
        raise HTTPException(
            status_code=status.HTTP_504_GATEWAY_TIMEOUT,
            detail="Request timed out.",
        ) from exc
    except NoHealthyBackendsError as exc:
        raise HTTPException(
            status_code=status.HTTP_503_SERVICE_UNAVAILABLE,
            detail="No healthy backends available.",
        ) from exc
