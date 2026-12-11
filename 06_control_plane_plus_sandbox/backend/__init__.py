# backend/__init__.py
import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

from control_plane import CodingAgentOrchestrator, PolicyEngine, SandboxManager
from sandbox import select_driver
from shared import CORS_ORIGINS, SANDBOX_BACKEND, SANDBOX_WARM_POOL_SIZE

from .api import router

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [CONTROL-PLANE] %(levelname)s %(message)s",
)
logger = logging.getLogger(__name__)


@asynccontextmanager
async def lifespan(app: FastAPI):
    driver = await select_driver(SANDBOX_BACKEND)
    policy = PolicyEngine()
    manager = SandboxManager(
        driver=driver,
        policy=policy,
        warm_pool_size=SANDBOX_WARM_POOL_SIZE,
    )
    await manager.start()
    orchestrator = CodingAgentOrchestrator(manager=manager)

    app.state.policy = policy
    app.state.manager = manager
    app.state.orchestrator = orchestrator
    try:
        yield
    finally:
        await manager.stop()


app = FastAPI(
    title="Control Plane + Isolated Execution Sandbox API",
    lifespan=lifespan,
)

# Allow the independently hosted static frontend (e.g., localhost:3000) to call the Control Plane API.
app.add_middleware(
    CORSMiddleware,
    allow_origins=CORS_ORIGINS,
    allow_methods=["GET", "POST", "DELETE", "OPTIONS"],
    allow_headers=["Content-Type", "Authorization", "Last-Event-ID"],
)

app.include_router(router)

__all__ = ["app"]
