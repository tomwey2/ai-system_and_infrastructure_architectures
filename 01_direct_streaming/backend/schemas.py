# backend/schemas.py
import os
from enum import StrEnum
from typing import Literal

from pydantic import BaseModel, Field

# --- Runtime & Guardrail Configuration ---
MAX_CONCURRENT_STREAMS = int(os.getenv("MAX_CONCURRENT_STREAMS", "50"))
TTFT_TIMEOUT_SECONDS = float(os.getenv("TTFT_TIMEOUT_SECONDS", "15.0"))
STREAM_TIMEOUT_SECONDS = float(os.getenv("STREAM_TIMEOUT_SECONDS", "30.0"))
SSE_KEEPALIVE_SECONDS = float(os.getenv("SSE_KEEPALIVE_SECONDS", "10.0"))
DISCONNECT_POLL_SECONDS = 0.5

# Allowed origins for the standalone static frontend (dev default: local http.server on port 3000)
CORS_ORIGINS = [
    origin.strip()
    for origin in os.getenv("CORS_ORIGINS", "http://localhost:3000,http://127.0.0.1:3000").split(",")
    if origin.strip()
]

# --- Optional Real Upstream Provider Configuration (OpenAI-compatible) ---
LLM_API_KEY = os.getenv("LLM_API_KEY", "").strip()
LLM_BASE_URL = os.getenv("LLM_BASE_URL", "https://api.openai.com/v1").rstrip("/")
DEFAULT_MODEL = os.getenv("LLM_MODEL", "gpt-4o-mini" if LLM_API_KEY else "mock-llm")


class EventType(StrEnum):
    MESSAGE_STARTED = "message.started"
    CONTEXT_RETRIEVED = "context.retrieved"
    LLM_DELTA = "llm.delta"
    MESSAGE_COMPLETED = "message.completed"
    MESSAGE_ERROR = "message.error"


class ChatMessage(BaseModel):
    role: Literal["system", "user", "assistant"]
    content: str = Field(..., min_length=1, max_length=16_000)


class ChatStreamRequest(BaseModel):
    prompt: str = Field(..., min_length=1, max_length=8_000)
    history: list[ChatMessage] = Field(default_factory=list, max_length=30)
    model: str = Field(default=DEFAULT_MODEL, min_length=1, max_length=128)
    include_context: bool = Field(
        default=False,
        description="Run a fast single-step retrieval (RAG) lookup before calling the LLM.",
    )


class HealthResponse(BaseModel):
    status: str
    provider: str
    active_streams: int
    max_concurrent_streams: int
