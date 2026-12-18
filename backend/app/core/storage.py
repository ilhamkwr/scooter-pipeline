"""Shared storage instance (local file:// or s3a://MinIO/S3)."""

from __future__ import annotations

from scooter_nodes.storage import Storage

from app.core.config import get_settings


def get_storage() -> Storage:
    settings = get_settings()
    return Storage(
        settings.storage_root,
        s3_endpoint=settings.s3_endpoint,
        access_key=settings.s3_access_key,
        secret_key=settings.s3_secret_key,
        region=settings.s3_region,
    )
