import asyncio
import json
import time
import uuid
from collections.abc import AsyncIterator

from fastapi import FastAPI
from fastapi.responses import StreamingResponse

from .schemas import (
    ChatChoice,
    ChatCompletionRequest,
    ChatCompletionResponse,
    ChatMessage,
)


def _sse_chunk(
    request_id: str,
    created: int,
    model: str,
    delta: dict[str, str],
    finish_reason: str | None,
) -> bytes:
    payload = {
        "id": request_id,
        "object": "chat.completion.chunk",
        "created": created,
        "model": model,
        "choices": [
            {
                "index": 0,
                "delta": delta,
                "finish_reason": finish_reason,
            }
        ],
    }
    encoded = json.dumps(payload, separators=(",", ":"))
    return f"data: {encoded}\n\n".encode("utf-8")


class MockBackend:
    async def generate(
        self, request: ChatCompletionRequest
    ) -> ChatCompletionResponse:
        last_message = request.messages[-1]
        content = f"Mock response to: {last_message.content}"

        return ChatCompletionResponse(
            id=f"chatcmpl-{uuid.uuid4().hex}",
            created=int(time.time()),
            model=request.model,
            choices=[
                ChatChoice(
                    message=ChatMessage(role="assistant", content=content),
                )
            ],
        )

    async def generate_stream(
        self, request: ChatCompletionRequest
    ) -> AsyncIterator[bytes]:
        content = f"Mock response to: {request.messages[-1].content}"
        request_id = f"chatcmpl-{uuid.uuid4().hex}"
        created = int(time.time())

        for index, offset in enumerate(range(0, len(content), 5)):
            delta: dict[str, str] = {}
            if index == 0:
                delta["role"] = "assistant"
            delta["content"] = content[offset : offset + 5]
            await asyncio.sleep(0)
            yield _sse_chunk(
                request_id,
                created,
                request.model,
                delta,
                finish_reason=None,
            )

        await asyncio.sleep(0)
        yield _sse_chunk(
            request_id,
            created,
            request.model,
            delta={},
            finish_reason="stop",
        )
        yield b"data: [DONE]\n\n"


mock_backend = MockBackend()
app = FastAPI(title="InferGate Mock Backend", version="0.1.0")


@app.get("/health")
async def health_check() -> dict[str, str]:
    return {"status": "ok"}


@app.post("/v1/chat/completions", response_model=ChatCompletionResponse)
async def create_chat_completion(
    request: ChatCompletionRequest,
) -> ChatCompletionResponse | StreamingResponse:
    if request.stream:
        return StreamingResponse(
            mock_backend.generate_stream(request),
            media_type="text/event-stream",
            headers={"Cache-Control": "no-cache"},
        )

    return await mock_backend.generate(request)
