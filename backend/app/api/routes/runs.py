"""Run status, per-node logs/preview and artifact downloads."""

from __future__ import annotations

import os

from fastapi import APIRouter, Depends, HTTPException, Query, Response
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.db import get_db
from app.core.security import require_roles
from app.core.storage import get_storage
from app.models import Run, RunNode, User
from app.services import executor
from app.services.executor import artifacts_for_run, node_payload, preview_node, run_summary

router = APIRouter(prefix="/api/runs", tags=["runs"])


def _get_run(db: Session, run_id: str) -> Run:
    run = db.get(Run, run_id)
    if run is None:
        raise HTTPException(status_code=404, detail="run not found")
    return run


@router.get("/{run_id}")
def get_run(run_id: str, db: Session = Depends(get_db), user: User = Depends(require_roles("viewer", "editor", "admin"))):
    run = _get_run(db, run_id)
    nodes = list(db.scalars(select(RunNode).where(RunNode.run_id == run.id).order_by(RunNode.node_id)))
    return {**run_summary(run), "nodes": [node_payload(n) for n in nodes]}


@router.get("/{run_id}/artifacts")
def run_artifacts(run_id: str, db: Session = Depends(get_db), user: User = Depends(require_roles("viewer", "editor", "admin"))):
    run = _get_run(db, run_id)
    return {"artifacts": artifacts_for_run(db, run)}


@router.get("/{run_id}/artifacts/download")
def download_artifact(
    run_id: str,
    path: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("viewer", "editor", "admin")),
):
    run = _get_run(db, run_id)
    allowed = {a.get("path") for a in artifacts_for_run(db, run)}
    if path not in allowed:
        raise HTTPException(status_code=404, detail="artifact not found for this run")
    storage = get_storage()
    data = storage.read_bytes(path)
    filename = os.path.basename(path.rstrip("/"))
    return Response(
        content=data,
        media_type="application/octet-stream",
        headers={"Content-Disposition": f'attachment; filename="{filename}"'},
    )


@router.get("/{run_id}/nodes/{node_id}/logs")
def node_logs(
    run_id: str,
    node_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("viewer", "editor", "admin")),
):
    run = _get_run(db, run_id)
    row = db.scalar(select(RunNode).where(RunNode.run_id == run.id, RunNode.node_id == node_id))
    if row is None:
        raise HTTPException(status_code=404, detail="node not found in run")
    log = row.log_tail or ""
    storage = get_storage()
    meta = storage.read_json(storage.join(row.output_path or "", "_meta.json"), default=None)
    if meta and meta.get("traceback"):
        log = log + "\n\n" + meta["traceback"]
    return {"log": log, "node": node_payload(row)}


@router.get("/{run_id}/nodes/{node_id}/preview")
def node_preview(
    run_id: str,
    node_id: str,
    limit: int = Query(default=100, ge=1, le=1000),
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("viewer", "editor", "admin")),
):
    run = _get_run(db, run_id)
    return preview_node(db, run, node_id, limit=limit)


@router.post("/{run_id}/retry")
def retry(run_id: str, db: Session = Depends(get_db), user: User = Depends(require_roles("editor", "admin"))):
    run = _get_run(db, run_id)
    new_run = executor.retry_run(db, run)
    return run_summary(new_run)
