# backend/__init__.py
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from redis.asyncio import ConnectionPool, Redis

from shared import CORS_ORIGINS, REDIS_URL

from .api import router

logging.basicConfig(level=logging.INFO, format="%(asctime)s [API] %(levelname)s %(message)s")


@asynccontextmanager
async def lifespan(app: FastAPI):
    pool = ConnectionPool.from_url(
        REDIS_URL,
        decode_responses=True,
        max_connections=200,  # Size according to max concurrent SSE streams per instance
    )
    app.state.redis = Redis(connection_pool=pool)
    try:
        yield
    finally:
        await app.state.redis.aclose()


app = FastAPI(title="AI Workflow Stateless Bridge", lifespan=lifespan)

# Allow the independently hosted static frontend (e.g., localhost:3000 or a CDN origin) to call the API.
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization", "Last-Event-ID"],
)

app.include_router(router)

__all__ = ["app"]
