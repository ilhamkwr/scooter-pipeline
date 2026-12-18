"""Environment-backed settings (no pydantic-settings dependency to keep the image small)."""

from __future__ import annotations

import os
from functools import lru_cache


def _b(name: str, default: bool) -> bool:
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in {"1", "true", "yes", "on"}


def _i(name: str, default: int) -> int:
    try:
        return int(os.environ.get(name, default))
    except ValueError:
        return default


def _s(name: str, default: str = "") -> str:
    return os.environ.get(name, default)


class Settings:
    def __init__(self) -> None:
        self.app_env = _s("APP_ENV", "development")
        self.secret_key = _s("SECRET_KEY", "dev-only-secret-change-me")
        self.access_token_expire_minutes = _i("ACCESS_TOKEN_EXPIRE_MINUTES", 720)
        self.database_url = _s("DATABASE_URL", "sqlite:///./scooter_platform.db")
        self.storage_root = _s("STORAGE_ROOT", "file://./storage")
        self.s3_endpoint = _s("S3_ENDPOINT") or None
        self.s3_access_key = _s("S3_ACCESS_KEY") or None
        self.s3_secret_key = _s("S3_SECRET_KEY") or None
        self.s3_region = _s("S3_REGION", "us-east-1")
        self.execution_backend = _s("EXECUTION_BACKEND", "local").lower()
        self.airflow_base_url = _s("AIRFLOW_BASE_URL", "http://localhost:8080").rstrip("/")
        self.airflow_admin_user = _s("AIRFLOW_ADMIN_USER", "admin")
        self.airflow_admin_password = _s("AIRFLOW_ADMIN_PASSWORD", "admin")
        self.airflow_dags_dir = _s("AIRFLOW_DAGS_DIR", "/opt/airflow/dags/generated")
        self.spark_runner_path = _s("SPARK_RUNNER_PATH", "/opt/runner/node_runner.py")
        self.spark_master = _s("SPARK_MASTER", "local[2]")
        self.spark_conn_id = _s("AIRFLOW_SPARK_CONN_ID", "spark_default")
        self.runner_dir = _s("SCOOTER_RUNNER_DIR", "/opt/runner")
        self.admin_email = _s("ADMIN_EMAIL", "admin@scooter.local").lower()
        self.admin_password = _s("ADMIN_PASSWORD", "admin12345")
        self.node_timeout_seconds = _i("NODE_TIMEOUT_SECONDS", 1800)
        self.worker_poll_seconds = _i("WORKER_POLL_SECONDS", 5)
        self.airflow_sync_inline = _b("AIRFLOW_SYNC_INLINE", False)
        self.cors_origins = _s("CORS_ORIGINS", "http://localhost:3000,http://localhost:8000")
        self.service_token = _s("SERVICE_TOKEN", "")

    @property
    def is_local_storage(self) -> bool:
        return not (self.storage_root.startswith("s3a://") or self.storage_root.startswith("s3://"))


@lru_cache
def get_settings() -> Settings:
    return Settings()
