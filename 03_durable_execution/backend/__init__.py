# backend/__init__.py
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware
from temporalio.client import Client
from temporalio.contrib.pydantic import pydantic_data_converter

from shared import CORS_ORIGINS, TEMPORAL_ADDRESS, TEMPORAL_NAMESPACE

from .api import router

logging.basicConfig(level=logging.INFO, format="%(asctime)s [API] %(levelname)s %(message)s")
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    app.state.temporal = None
    try:
        app.state.temporal = await Client.connect(
            TEMPORAL_ADDRESS,
            namespace=TEMPORAL_NAMESPACE,
            data_converter=pydantic_data_converter,
        )
        logger.info(
            "Connected to Temporal server (address=%s, namespace=%s)",
            TEMPORAL_ADDRESS,
            TEMPORAL_NAMESPACE,
        )
    except Exception as exc:
        logger.warning(
            "Temporal server not reachable at startup (%s); will retry lazily on requests: %s",
            TEMPORAL_ADDRESS,
            exc,
        )
    yield


app = FastAPI(title="Durable Execution API Gateway (Temporal)", lifespan=lifespan)

# Allow the independently hosted static frontend (e.g., localhost:3000 or a CDN origin) to call the API.
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["GET", "POST", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization"],
)

app.include_router(router)

__all__ = ["app"]
