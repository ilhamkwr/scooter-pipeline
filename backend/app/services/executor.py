"""Run orchestration: create runs, dispatch to local/Airflow, sync status, previews."""

from __future__ import annotations

import datetime as dt
import json
import os
import subprocess
import sys
import tempfile
import threading
import time
import uuid
from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core.db import SessionLocal
from app.core.storage import get_storage
from app.models import Connection, Pipeline, Run, RunNode
from app.services import airflow_client
from app.services.compiler import generate_dag, write_dag
from app.services.connections import resolve_many
from app.services.catalog import node_runner_path
from app.services.execution import run_pipeline_local


class RunError(RuntimeError):
    pass


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _storage():
    return get_storage()


def _run_dir(pipeline_id: str, run_id: str) -> str:
    return _storage().join(_storage().root, "runs", pipeline_id, run_id)


def _connections_map(db: Session) -> dict[str, dict]:
    return resolve_many(list(db.scalars(select(Connection)).all()))


def _parse(value: str | None):
    if not value:
        return None
    try:
        return dt.datetime.fromisoformat(value)
    except ValueError:
        return None


def _apply_meta(row: RunNode, meta: dict, log: str) -> None:
    row.status = meta.get("status", row.status)
    row.error = meta.get("error")
    row.duration_ms = meta.get("duration_ms")
    row.started_at = _parse(meta.get("started_at"))
    row.finished_at = _parse(meta.get("finished_at"))
    logs = log or row.log_tail or ""
    row.log_tail = logs[-6000:] if logs else None
    ports = meta.get("ports") or {}
    row.rows = sum(int(p.get("rows") or 0) for p in ports.values()) or meta.get("rows")
    schema = next(iter(ports.values())).get("schema") if ports else meta.get("input_schema")
    row.schema = schema
    artifacts: list[dict] = []
    for port, p in ports.items():
        for art in p.get("artifacts") or []:
            artifacts.append({**art, "port": port})
    for art in (meta.get("metrics") or {}).get("artifacts") or []:
        artifacts.append({**art, "port": "sink"})
    row.artifacts = artifacts or None


def create_run(db: Session, pipeline: Pipeline, spec: dict, user_id: str | None, trigger: str = "manual") -> Run:
    run = Run(
        pipeline_id=pipeline.id,
        pipeline_version=pipeline.current_version,
        spec=spec,
        trigger=trigger,
        status="running",
        triggered_by=user_id,
    )
    db.add(run)
    db.flush()
    run_dir = _run_dir(pipeline.id, run.id)
    for node in spec.get("nodes", []):
        db.add(
            RunNode(
                run_id=run.id,
                node_id=node["id"],
                node_type=node["type"],
                status="pending",
                output_path=_storage().join(run_dir, node["id"]),
            )
        )
    db.commit()
    db.refresh(run)
    return run


def start_run(db: Session, run: Run) -> Run:
    settings = get_settings()
    run.started_at = run.started_at or _utcnow()
    if settings.execution_backend == "airflow":
        _start_airflow_run(db, run)
    else:
        _start_local_run(db, run)
    db.refresh(run)
    return run


def _start_local_run(db: Session, run: Run) -> None:
    settings = get_settings()
    spec = run.spec
    connections = _connections_map(db)
    run.status = "running"
    db.commit()

    def on_node(node_id: str, meta: dict, log: str) -> None:
        row = db.scalar(select(RunNode).where(RunNode.run_id == run.id, RunNode.node_id == node_id))
        if row is not None:
            _apply_meta(row, meta, log)
            db.commit()

    try:
        result = run_pipeline_local(
            spec=spec,
            run_id=run.id,
            pipeline_id=run.pipeline_id,
            storage_root=_storage().root,
            connections=connections,
            master=settings.spark_master,
            timeout=settings.node_timeout_seconds,
            on_node=on_node,
        )
    except Exception as exc:  # noqa: BLE001
        run.status = "failed"
        run.error = f"{type(exc).__name__}: {exc}"
        run.finished_at = _utcnow()
        db.commit()
        return

    _sync_all_from_meta(db, run)
    if result.get("status") == "success":
        run.status = "success"
        run.error = None
    else:
        run.status = "failed"
        run.error = result.get("error") or "node failed"
        nid = result.get("failed_node")
        if nid is not None:
            row = db.scalar(select(RunNode).where(RunNode.run_id == run.id, RunNode.node_id == nid))
            if row is not None and row.status == "pending":
                row.status = "failed"
        done = set((result.get("results") or {}).keys())
        for node in spec.get("nodes", []):
            if node["id"] not in done:
                row = db.scalar(select(RunNode).where(RunNode.run_id == run.id, RunNode.node_id == node["id"]))
                if row is not None and row.status == "pending":
                    row.status = "skipped"
    run.finished_at = _utcnow()
    db.commit()


def _sync_all_from_meta(db: Session, run: Run) -> None:
    for row in db.scalars(select(RunNode).where(RunNode.run_id == run.id)):
        meta = _storage().read_json(_storage().join(row.output_path or "", "_meta.json"), default=None)
        if meta:
            _apply_meta(row, meta, "")
    db.commit()


# ── Airflow execution backend ────────────────────────────────────────────
def _start_airflow_run(db: Session, run: Run) -> None:
    settings = get_settings()
    from app.models import PipelineVersion

    published = db.scalar(
        select(PipelineVersion)
        .where(PipelineVersion.pipeline_id == run.pipeline_id, PipelineVersion.status == "published")
        .order_by(PipelineVersion.version.desc())
    )
    dag_id = published.dag_id if published and published.dag_id else f"pl_{run.pipeline_id}"
    dag_run_id = f"manual_{uuid.uuid4().hex[:12]}"
    run.airflow_dag_run_id = dag_run_id
    db.commit()

    client = airflow_client.AirflowClient(
        settings.airflow_base_url,
        settings.airflow_admin_user,
        settings.airflow_admin_password,
    )
    try:
        client.trigger(dag_id, dag_run_id, conf={"run_id": run.id, "pipeline_id": run.pipeline_id})
    except airflow_client.AirflowError as exc:
        run.status = "failed"
        run.error = f"failed to trigger Airflow DAG: {exc}"
        run.finished_at = _utcnow()
        db.commit()
        return

    if settings.airflow_sync_inline:
        _poll_airflow(db, run, client, timeout=settings.node_timeout_seconds)
    else:
        threading.Thread(target=_poll_airflow_thread, args=(run.id, client, settings), daemon=True).start()


def _poll_airflow_thread(run_id: str, client: airflow_client.AirflowClient, settings) -> None:
    deadline = time.time() + settings.node_timeout_seconds
    while time.time() < deadline:
        try:
            db = SessionLocal()
            try:
                run = db.get(Run, run_id)
                if run is None:
                    return
                _poll_airflow(db, run, client)
            finally:
                db.close()
        except Exception:  # noqa: BLE001
            pass
        time.sleep(settings.worker_poll_seconds)


def _poll_airflow(db: Session, run: Run, client: airflow_client.AirflowClient) -> None:
    dag_run_id = run.airflow_dag_run_id
    if not dag_run_id:
        return
    tasks: list[dict] = []
    try:
        tasks = client.task_instances(dag_run_id)
    except airflow_client.AirflowError:
        tasks = []
    if tasks:
        by_task = {t.get("task_id"): t for t in tasks}
        for node in run.spec.get("nodes", []):
            tid = _task_id_for(run.pipeline_id, node["id"])
            info = by_task.get(tid)
            if info is None:
                continue
            row = db.scalar(select(RunNode).where(RunNode.run_id == run.id, RunNode.node_id == node["id"]))
            if row is None:
                continue
            state = airflow_client.map_state(info.get("state"))
            if row.status in ("success", "failed", "skipped") and state == row.status:
                continue
            row.status = state
            if state in ("success", "failed", "skipped"):
                meta = _storage().read_json(
                    _storage().join(_run_dir(run.pipeline_id, run.id), node["id"], "_meta.json"), default=None
                )
                if meta:
                    _apply_meta(row, meta, "")
    db.commit()

    try:
        payload = client.dag_run(dag_run_id)
    except airflow_client.AirflowError:
        return
    state = payload.get("state")
    if state in ("success", "failed", "removed"):
        run.status = "success" if state == "success" else "failed"
        if state != "success":
            run.error = run.error or f"Airflow DAG run finished with state {state}"
        run.finished_at = _utcnow()
        db.commit()


def _task_id_for(pipeline_id: str, node_id: str) -> str:
    import re

    base = re.sub(r"[^A-Za-z0-9_]", "_", node_id) or "node"
    return f"n_{base}" if base[0].isdigit() else base


def get_run(db: Session, run_id: str) -> Run | None:
    return db.get(Run, run_id)


def run_summary(run: Run) -> dict:
    nodes = list(getattr(run, "nodes", []) or [])
    return {
        "id": run.id,
        "pipeline_id": run.pipeline_id,
        "pipeline_version": run.pipeline_version,
        "trigger": run.trigger,
        "status": run.status,
        "requested_at": run.requested_at.isoformat() if run.requested_at else None,
        "started_at": run.started_at.isoformat() if run.started_at else None,
        "finished_at": run.finished_at.isoformat() if run.finished_at else None,
        "error": run.error,
        "execution_backend": run.execution_backend,
        "airflow_dag_run_id": run.airflow_dag_run_id,
        "node_count": len(nodes),
        "success_count": sum(1 for n in nodes if n.status == "success"),
        "failed_count": sum(1 for n in nodes if n.status == "failed"),
    }


def node_payload(row: RunNode) -> dict:
    return {
        "node_id": row.node_id,
        "node_type": row.node_type,
        "status": row.status,
        "rows": row.rows,
        "schema": row.schema,
        "duration_ms": row.duration_ms,
        "error": row.error,
        "artifacts": row.artifacts,
        "output_path": row.output_path,
        "started_at": row.started_at.isoformat() if row.started_at else None,
        "finished_at": row.finished_at.isoformat() if row.finished_at else None,
        "log_tail": row.log_tail,
    }


def artifacts_for_run(db: Session, run: Run) -> list[dict]:
    out: list[dict] = []
    nodes = list(db.scalars(select(RunNode).where(RunNode.run_id == run.id).order_by(RunNode.node_id)))
    for row in nodes:
        for art in row.artifacts or []:
            out.append(
                {
                    "filename": art.get("filename"),
                    "path": art.get("path"),
                    "content_type": art.get("content_type"),
                    "rows": art.get("rows"),
                    "node_id": row.node_id,
                    "port": art.get("port"),
                }
            )
    return out


def preview_node(db: Session, run: Run, node_id: str, limit: int = 100) -> dict:
    """Run the chain up to ``node_id`` with the real runner (limit rows) and return samples."""
    from fastapi import HTTPException

    settings = get_settings()
    if node_id not in {n["id"] for n in run.spec.get("nodes", [])}:
        raise HTTPException(status_code=404, detail=f"unknown node '{node_id}'")

    connections = _connections_map(db)
    conn_file = os.path.join(tempfile.gettempdir(), f"scooter-conn-{uuid.uuid4().hex}.json")
    result_file = os.path.join(tempfile.gettempdir(), f"scooter-preview-{uuid.uuid4().hex}.json")
    with open(conn_file, "w", encoding="utf-8") as fh:
        json.dump(connections, fh)
    cmd = [
        sys.executable,
        node_runner_path(),
        "preview",
        "--pipeline-spec",
        json.dumps(run.spec),
        "--node-id",
        node_id,
        "--limit",
        str(limit),
        "--run-context",
        json.dumps({"pipeline_id": run.pipeline_id, "run_id": run.id}),
        "--connections-file",
        conn_file,
        "--result-file",
        result_file,
        "--spark-master",
        settings.spark_master,
    ]
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=settings.node_timeout_seconds)
        if os.path.exists(result_file):
            with open(result_file, encoding="utf-8") as fh:
                return json.load(fh)
        raise RunError(f"preview failed: {(proc.stderr or proc.stdout)[-1500:]}")
    finally:
        for path in (conn_file, result_file):
            try:
                os.unlink(path)
            except OSError:
                pass


def retry_run(db: Session, run: Run) -> Run:
    """Retry = new run of the same spec (history stays auditable)."""
    pipeline = db.get(Pipeline, run.pipeline_id)
    if pipeline is None:
        raise RunError("pipeline no longer exists")
    new_run = create_run(db, pipeline, run.spec, run.triggered_by, trigger="manual")
    return start_run(db, new_run)
