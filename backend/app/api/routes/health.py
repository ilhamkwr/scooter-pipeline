"""Health/readiness endpoints (no auth)."""

from __future__ import annotations

import os

from fastapi import APIRouter

from app.core.config import get_settings
from app.services.catalog import runner_dir

router = APIRouter(tags=["health"])


@router.get("/api/health")
def health():
    settings = get_settings()
    return {
        "status": "ok",
        "app": "scooter-pipeline",
        "version": "0.1.0",
        "environment": settings.app_env,
        "execution_backend": settings.execution_backend,
        "storage_root": settings.storage_root,
        "runner_dir": runner_dir(),
        "runner_present": os.path.isfile(os.path.join(runner_dir(), "node_runner.py")),
        "airflow_base_url": settings.airflow_base_url,
    }
