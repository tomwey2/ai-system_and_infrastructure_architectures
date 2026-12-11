# backend/__init__.py
import logging
from contextlib import asynccontextmanager

import httpx
from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from .api import router
from .provider import LLMProvider, MockLLMProvider, OpenAICompatibleProvider
from .schemas import (
    CORS_ORIGINS,
    LLM_API_KEY,
    LLM_BASE_URL,
    MAX_CONCURRENT_STREAMS,
    TTFT_TIMEOUT_SECONDS,
)

logging.basicConfig(level=logging.INFO, format="%(asctime)s [BFF] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    http_client = httpx.AsyncClient(
        timeout=httpx.Timeout(
            connect=5.0,
            read=TTFT_TIMEOUT_SECONDS,
            write=10.0,
            pool=5.0,
        ),
        limits=httpx.Limits(
            max_connections=MAX_CONCURRENT_STREAMS + 10,
            max_keepalive_connections=MAX_CONCURRENT_STREAMS,
        ),
    )

    if LLM_API_KEY:
        provider: LLMProvider = OpenAICompatibleProvider(
            client=http_client,
            base_url=LLM_BASE_URL,
            api_key=LLM_API_KEY,
        )
        logger.info("Configured upstream provider: openai-compatible (%s)", LLM_BASE_URL)
    else:
        provider = MockLLMProvider()
        logger.info("Configured upstream provider: mock (set LLM_API_KEY to use a live API)")

    app.state.http_client = http_client
    app.state.provider = provider
    app.state.active_streams = 0

    try:
        yield
    finally:
        await http_client.aclose()


app = FastAPI(title="Direct Streaming BFF / API Proxy", lifespan=lifespan)

# Allow the independently hosted static frontend (e.g., localhost:3000 or a CDN origin) to call the API.
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization"],
    expose_headers=["X-Request-ID"],
)

app.include_router(router)

__all__ = ["app"]
