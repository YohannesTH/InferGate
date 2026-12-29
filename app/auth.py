import asyncio
import time
from collections.abc import Callable, Mapping

from fastapi import HTTPException, Request, status


class APIKeyRateLimiter:
    """Independent fixed-window request limits for each API key."""

    def __init__(
        self,
        limits: Mapping[str, int],
        window_seconds: float = 60.0,
        clock: Callable[[], float] = time.monotonic,
    ) -> None:
        if not limits:
            raise ValueError("At least one API key limit is required.")
        if any(limit <= 0 for limit in limits.values()):
            raise ValueError("API key limits must be positive.")
        if window_seconds <= 0:
            raise ValueError("Rate limit window must be positive.")

        self._limits = dict(limits)
        self._window_seconds = window_seconds
        self._clock = clock
        self._windows: dict[str, tuple[float, int]] = {}
        self._lock = asyncio.Lock()

    def is_valid(self, api_key: str) -> bool:
        return api_key in self._limits

    async def consume(self, api_key: str) -> bool:
        async with self._lock:
            limit = self._limits[api_key]
            now = self._clock()
            window_start, count = self._windows.get(api_key, (now, 0))
            if now - window_start >= self._window_seconds:
                window_start, count = now, 0

            if count >= limit:
                self._windows[api_key] = (window_start, count)
                return False

            self._windows[api_key] = (window_start, count + 1)
            return True


def parse_api_key_limits(raw: str) -> dict[str, int]:
    limits: dict[str, int] = {}
    for entry in raw.split(","):
        entry = entry.strip()
        if not entry:
            continue

        key, separator, limit_text = entry.rpartition(":")
        key = key.strip()
        limit_text = limit_text.strip()
        if not separator or not key or not limit_text.isdigit():
            raise ValueError(
                "API_KEYS entries must use key:requests_per_minute format."
            )

        limit = int(limit_text)
        if limit <= 0:
            raise ValueError("API key limits must be positive.")
        if key in limits:
            raise ValueError("API_KEYS contains a duplicate key.")
        limits[key] = limit

    if not limits:
        raise ValueError("API_KEYS must contain at least one key:limit entry.")
    return limits


def _unauthorized() -> HTTPException:
    return HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Missing or invalid API key.",
        headers={"WWW-Authenticate": "Bearer"},
    )


async def authenticate_request(request: Request) -> str:
    authorization = request.headers.get("Authorization")
    if authorization is None:
        raise _unauthorized()

    scheme, separator, credentials = authorization.partition(" ")
    if not separator or scheme.lower() != "bearer":
        raise _unauthorized()

    api_key = credentials.strip()
    limiter = request.app.state.api_key_rate_limiter
    if not api_key or not limiter.is_valid(api_key):
        raise _unauthorized()

    if not await limiter.consume(api_key):
        raise HTTPException(
            status_code=status.HTTP_429_TOO_MANY_REQUESTS,
            detail="Rate limit exceeded.",
        )
    return api_key
