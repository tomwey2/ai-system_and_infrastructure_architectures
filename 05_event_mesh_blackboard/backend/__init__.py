# backend/__init__.py
import logging
from collections import deque
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from mesh import EventMeshClient
from shared import (
    BLACKBOARD_BUCKET,
    CORS_ORIGINS,
    MESH_STREAM_NAME,
    MESH_SUBJECT_PREFIX,
    NATS_URL,
)

from .api import router

logging.basicConfig(level=logging.INFO, format="%(asctime)s [GATEWAY] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    mesh = EventMeshClient(
        nats_url=NATS_URL,
        stream_name=MESH_STREAM_NAME,
        subject_prefix=MESH_SUBJECT_PREFIX,
        blackboard_bucket=BLACKBOARD_BUCKET,
    )
    await mesh.connect(client_name="mesh-gateway")
    app.state.mesh = mesh
    app.state.webhook_deliveries = deque(maxlen=50)
    try:
        yield
    finally:
        await mesh.close()


app = FastAPI(title="Event Mesh & Blackboard Gateway (NATS JetStream + KV)", lifespan=lifespan)

# Allow the independently hosted static frontend (e.g., localhost:3000 or a CDN origin) to call the API.
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization", "X-Mesh-Signature"],
)

app.include_router(router)

__all__ = ["app"]
