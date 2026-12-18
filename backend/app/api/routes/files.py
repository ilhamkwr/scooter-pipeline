"""Uploaded Excel/CSV files referenced by nodes via file_id."""

from __future__ import annotations

import os

from fastapi import APIRouter, Depends, File, HTTPException, Response, UploadFile, status
from sqlalchemy.orm import Session

from app.core.db import get_db
from app.core.security import require_roles
from app.models import User
from app.services import files as svc

router = APIRouter(prefix="/api/files", tags=["files"])

ALLOWED_EXT = {".xlsx", ".xls", ".csv", ".json", ".parquet"}


@router.get("")
def list_files(db: Session = Depends(get_db), user: User = Depends(require_roles("viewer", "editor", "admin"))):
    return [svc.public_dict(r) for r in svc.list_all(db)]


@router.post("", status_code=201)
async def upload_file(
    file: UploadFile = File(...),
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("editor", "admin")),
):
    filename = file.filename or "upload"
    ext = os.path.splitext(filename)[1].lower()
    if ext not in ALLOWED_EXT:
        raise HTTPException(status_code=400, detail=f"unsupported file type '{ext}'")
    data = await file.read()
    try:
        row = svc.save(db, filename, file.content_type, data, user.id)
    except ValueError as exc:
        raise HTTPException(status_code=413, detail=str(exc)) from exc
    return {**svc.public_dict(row), "storage_path": row.storage_path}


@router.get("/{file_id}/download")
def download_file(
    file_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("viewer", "editor", "admin")),
):
    row = svc.get(db, file_id)
    if row is None:
        raise HTTPException(status_code=404, detail="file not found")
    data = svc.read_bytes(row)
    return Response(
        content=data,
        media_type=row.content_type or "application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{row.filename}"'},
    )


@router.delete("/{file_id}", status_code=204)
def delete_file(
    file_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("editor", "admin")),
):
    row = svc.get(db, file_id)
    if row is None:
        raise HTTPException(status_code=404, detail="file not found")
    db.delete(row)
    db.commit()
    return None
