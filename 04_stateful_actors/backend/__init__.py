# backend/__init__.py
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from actor import ActorRegistry
from shared import (
    ACTOR_DB_PATH,
    ACTOR_IDLE_TTL_SECONDS,
    ACTOR_SWEEP_INTERVAL_SECONDS,
    CORS_ORIGINS,
    TOKEN_DELAY_MS,
)

from .api import router

logging.basicConfig(level=logging.INFO, format="%(asctime)s [ACTOR] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    registry = ActorRegistry(
        db_path=ACTOR_DB_PATH,
        idle_ttl_seconds=ACTOR_IDLE_TTL_SECONDS,
        sweep_interval_seconds=ACTOR_SWEEP_INTERVAL_SECONDS,
        token_delay_ms=TOKEN_DELAY_MS,
    )
    await registry.start()
    app.state.registry = registry
    try:
        yield
    finally:
        await registry.stop()


app = FastAPI(title="Stateful Actors Realtime Gateway (WebSocket + Virtual Actors)", lifespan=lifespan)

# Allow the independently hosted static frontend (e.g., localhost:3000 or a CDN origin) to call the API.
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization"],
)

app.include_router(router)

__all__ = ["app"]
