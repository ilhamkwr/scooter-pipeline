"""Uploaded file handling (Excel/CSV) referenced by nodes via file_id."""

from __future__ import annotations

import uuid
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.storage import get_storage
from app.models import FileObject

MAX_UPLOAD_BYTES = 200 * 1024 * 1024


def save(db: Session, filename: str, content_type: str | None, data: bytes, user_id: str | None) -> FileObject:
    if len(data) > MAX_UPLOAD_BYTES:
        raise ValueError(f"file too large ({len(data)} bytes, max {MAX_UPLOAD_BYTES})")
    storage = get_storage()
    file_id = uuid.uuid4().hex
    ext = filename.rsplit(".", 1)[-1].lower() if "." in filename else "bin"
    rel_path = storage.join(storage.root, "uploads", "default", file_id, filename)
    storage.write_bytes(rel_path, data)
    row = FileObject(
        id=file_id,
        filename=filename,
        content_type=content_type,
        size=len(data),
        storage_path=rel_path,
        uploaded_by=user_id,
    )
    db.add(row)
    db.commit()
    db.refresh(row)
    return row


def list_all(db: Session) -> list[FileObject]:
    return list(db.scalars(select(FileObject).order_by(FileObject.created_at.desc())))


def get(db: Session, file_id: str) -> FileObject | None:
    return db.get(FileObject, file_id)


def read_bytes(row: FileObject) -> bytes:
    return get_storage().read_bytes(row.storage_path)


def public_dict(row: FileObject) -> dict:
    return {
        "id": row.id,
        "filename": row.filename,
        "content_type": row.content_type,
        "size": row.size,
        "created_at": row.created_at.isoformat() if row.created_at else None,
        "uploaded_by": row.uploaded_by,
    }
