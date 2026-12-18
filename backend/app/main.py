"""FastAPI application entry point for Scooter Pipeline."""

from __future__ import annotations

import logging
from contextlib import asynccontextmanager

from fastapi import FastAPI
from fastapi.middleware.cors import CORSMiddleware

import os
import pathlib
import sys

# The runner package (node catalog + node_runner) is consumed by the backend at
# runtime, but is not installed into the backend environment. Make it importable
# from the repo layout so `uvicorn app.main:app` works from `backend/`.
_RUNNER_DIR = os.environ.get("SCOOTER_RUNNER_DIR") or str(
    pathlib.Path(__file__).resolve().parents[2] / "runner"
)
if os.path.isdir(_RUNNER_DIR) and _RUNNER_DIR not in sys.path:
    sys.path.insert(0, _RUNNER_DIR)

from app.api.routes import auth, connections, files, health, internal, nodes, pipelines, runs
from app.core.config import get_settings
from app.core.db import init_db
from app.core.security import get_or_create_user

logging.basicConfig(level=logging.INFO)
logger = logging.getLogger("scooter_api")


@asynccontextmanager
async def lifespan(_app: FastAPI):
    init_db()
    settings = get_settings()
    from app.core.db import SessionLocal

    db = SessionLocal()
    try:
        get_or_create_user(
            db,
            email=settings.admin_email,
            password=settings.admin_password,
            name="Admin",
            role="admin",
        )
    finally:
        db.close()
    logger.info(
        "scooter-pipeline backend ready (storage=%s, execution=%s)",
        settings.storage_root,
        settings.execution_backend,
    )
    yield


def create_app() -> FastAPI:
    settings = get_settings()
    app = FastAPI(title="Scooter Pipeline API", version="0.1.0", lifespan=lifespan)
    origins = [o.strip() for o in settings.cors_origins.split(",") if o.strip()]
    app.add_middleware(
        CORSMiddleware,
        allow_origins=origins,
        allow_credentials=True,
        allow_methods=["*"],
        allow_headers=["*"],
    )

    app.include_router(health.router)
    app.include_router(auth.router)
    app.include_router(nodes.router)
    app.include_router(connections.router)
    app.include_router(files.router)
    app.include_router(pipelines.router)
    app.include_router(runs.router)
    app.include_router(internal.router)

    @app.get("/")
    def index():
        return {"service": "scooter-pipeline-api", "docs": "/docs", "health": "/api/health"}

    return app


app = create_app()
