"""Pipeline CRUD, validation, publishing (compile DAG) and runs."""

from __future__ import annotations

import datetime as dt

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core.db import get_db
from app.core.security import require_roles
from app.models import AuditLog, Connection, FileObject, Pipeline, PipelineVersion, Run, User
from app.services import executor
from app.services.compiler import generate_dag, write_dag
from app.services.validator import validate_pipeline

router = APIRouter(prefix="/api/pipelines", tags=["pipelines"])


class SpecIn(BaseModel):
    id: str = Field(min_length=1, max_length=120)
    name: str = ""
    description: str = ""
    schedule: str | None = None
    timezone: str = "Asia/Jakarta"
    default_args: dict = Field(default_factory=dict)
    nodes: list[dict]
    edges: list[dict]


class CreatePipelineIn(BaseModel):
    name: str
    spec: SpecIn
    description: str = ""


def _utcnow() -> dt.datetime:
    return dt.datetime.now(dt.timezone.utc)


def _audit(db: Session, user: User | None, action: str, entity: str, entity_id: str | None, details: dict | None = None) -> None:
    db.add(AuditLog(user_id=getattr(user, "id", None), action=action, entity=entity, entity_id=entity_id, details=details))


def _get_pipeline(db: Session, pipeline_id: str) -> Pipeline:
    pipeline = db.get(Pipeline, pipeline_id)
    if pipeline is None:
        raise HTTPException(status_code=404, detail="pipeline not found")
    return pipeline


def _version(pipeline: Pipeline) -> PipelineVersion:
    if pipeline.version is None:
        raise HTTPException(status_code=409, detail="pipeline has no spec yet")
    return pipeline.version


def _known_ids(db: Session) -> tuple[set[str], set[str]]:
    return (
        {c.id for c in db.scalars(select(Connection)).all()},
        {f.id for f in db.scalars(select(FileObject)).all()},
    )


def _detail(pipeline: Pipeline, db: Session) -> dict:
    version = _version(pipeline)
    last_run = db.get(Run, pipeline.last_run_id) if pipeline.last_run_id else None
    runs = list(
        db.scalars(select(Run).where(Run.pipeline_id == pipeline.id).order_by(Run.requested_at.desc()).limit(20))
    )
    return {
        "id": pipeline.id,
        "name": pipeline.name,
        "description": pipeline.description,
        "created_by": pipeline.created_by,
        "current_version": version.version,
        "last_run_id": pipeline.last_run_id,
        "last_run_status": pipeline.last_run_status,
        "current": {
            "version": version.version,
            "status": version.status,
            "spec": version.spec,
            "dag_id": version.dag_id,
            "compiled_at": version.compiled_at.isoformat() if version.compiled_at else None,
            "published_at": version.published_at.isoformat() if version.published_at else None,
        },
        "last_run": {
            "id": last_run.id,
            "status": last_run.status,
            "requested_at": last_run.requested_at.isoformat() if last_run and last_run.requested_at else None,
        }
        if last_run
        else None,
        "recent_runs": [executor.run_summary(r) for r in runs],
    }


@router.post("", status_code=201)
def create_pipeline(payload: CreatePipelineIn, db: Session = Depends(get_db), user: User = Depends(require_roles("editor", "admin"))):
    if db.scalar(select(Pipeline).where(Pipeline.id == payload.spec.id)):
        raise HTTPException(status_code=409, detail=f"pipeline id '{payload.spec.id}' already exists")
    spec = payload.spec.model_dump(exclude={"name", "description"})
    spec["name"] = payload.spec.name or payload.name
    pipeline = Pipeline(
        id=spec["id"],
        name=payload.name,
        description=payload.description or payload.spec.description,
        created_by=user.id,
        current_version=1,
    )
    db.add(pipeline)
    db.flush()
    pipeline.version = PipelineVersion(
        pipeline_id=pipeline.id,
        version=1,
        spec=spec,
        status="draft",
        created_by=user.id,
    )
    _audit(db, user, "pipeline.create", "pipeline", pipeline.id, {"version": 1})
    db.commit()
    db.refresh(pipeline)
    return _detail(pipeline, db)


@router.get("")
def list_pipelines(db: Session = Depends(get_db), user: User = Depends(require_roles("viewer", "editor", "admin"))):
    pipelines = list(db.scalars(select(Pipeline).order_by(Pipeline.updated_at.desc())))
    out = []
    for pipeline in pipelines:
        version = pipeline.version
        last_run = db.get(Run, pipeline.last_run_id) if pipeline.last_run_id else None
        out.append(
            {
                "id": pipeline.id,
                "name": pipeline.name,
                "description": pipeline.description,
                "current_version": version.version if version else 0,
                "status": version.status if version else None,
                "node_count": len((version.spec or {}).get("nodes", [])) if version else 0,
                "last_run": {
                    "id": last_run.id,
                    "status": last_run.status,
                    "requested_at": last_run.requested_at.isoformat() if last_run and last_run.requested_at else None,
                }
                if last_run
                else None,
                "updated_at": pipeline.updated_at.isoformat() if pipeline.updated_at else None,
            }
        )
    return out


@router.get("/{pipeline_id}")
def get_pipeline(pipeline_id: str, db: Session = Depends(get_db), user: User = Depends(require_roles("viewer", "editor", "admin"))):
    return _detail(_get_pipeline(db, pipeline_id), db)


@router.put("/{pipeline_id}")
def save_draft(
    pipeline_id: str,
    payload: SpecIn,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("editor", "admin")),
):
    pipeline = _get_pipeline(db, pipeline_id)
    version = _version(pipeline)
    spec = payload.model_dump(exclude={"name", "description"})
    spec["name"] = payload.name or pipeline.name
    version.spec = spec
    version.status = "draft"
    version.published_at = None
    version.dag_id = None
    version.compiled_at = None
    pipeline.name = payload.name or pipeline.name
    if payload.description:
        pipeline.description = payload.description
    _audit(db, user, "pipeline.draft_updated", "pipeline", pipeline.id, {"version": version.version})
    db.commit()
    db.refresh(pipeline)
    return _detail(pipeline, db)


@router.post("/{pipeline_id}/validate")
def validate(pipeline_id: str, db: Session = Depends(get_db), user: User = Depends(require_roles("viewer", "editor", "admin"))):
    pipeline = _get_pipeline(db, pipeline_id)
    version = _version(pipeline)
    connection_ids, file_ids = _known_ids(db)
    result = validate_pipeline(version.spec, connection_ids=connection_ids, file_ids=file_ids)
    return result.to_dict()


@router.post("/{pipeline_id}/publish")
def publish(
    pipeline_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("editor", "admin")),
):
    settings = get_settings()
    pipeline = _get_pipeline(db, pipeline_id)
    version = _version(pipeline)
    connection_ids, file_ids = _known_ids(db)
    result = validate_pipeline(version.spec, connection_ids=connection_ids, file_ids=file_ids)
    if not result.valid:
        raise HTTPException(status_code=422, detail={"errors": result.errors, "warnings": result.warnings})

    next_version = version.version + 1
    artifact = generate_dag(
        version.spec,
        spark_runner_path=settings.spark_runner_path,
        storage_root=settings.storage_root,
        spark_conn_id=settings.spark_conn_id,
    )
    written = None
    if settings.execution_backend == "airflow":
        try:
            written = write_dag(artifact, settings.airflow_dags_dir)
        except OSError:
            written = None

    version.version = next_version
    version.status = "published"
    version.dag_id = artifact.dag_id
    version.dag_source = artifact.source
    version.compiled_at = _utcnow()
    version.published_at = _utcnow()
    pipeline.current_version = next_version
    _audit(db, user, "pipeline.published", "pipeline", pipeline.id, {"version": next_version, "dag_id": artifact.dag_id})
    db.commit()
    return {
        "version": next_version,
        "dag_id": artifact.dag_id,
        "dag_filename": artifact.filename,
        "dag_path": written,
        "valid": True,
        "warnings": [w.to_dict() for w in result.warnings],
    }


@router.post("/{pipeline_id}/run")
def run_pipeline(
    pipeline_id: str,
    payload: dict | None = None,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("editor", "admin")),
):
    pipeline = _get_pipeline(db, pipeline_id)
    version = _version(pipeline)
    if version.status != "published" and get_settings().execution_backend == "airflow":
        raise HTTPException(status_code=409, detail="pipeline must be published before running")
    run = executor.create_run(db, pipeline, version.spec, user.id, trigger="manual")
    executor.start_run(db, run)
    pipeline.last_run_id = run.id
    pipeline.last_run_status = run.status
    db.commit()
    return executor.run_summary(run)


@router.get("/{pipeline_id}/runs")
def pipeline_runs(
    pipeline_id: str,
    limit: int = 50,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("viewer", "editor", "admin")),
):
    _get_pipeline(db, pipeline_id)
    runs = list(
        db.scalars(
            select(Run)
            .where(Run.pipeline_id == pipeline_id)
            .order_by(Run.requested_at.desc())
            .limit(max(1, min(limit, 200)))
        )
    )
    return [executor.run_summary(r) for r in runs]


@router.delete("/{pipeline_id}", status_code=204)
def delete_pipeline(
    pipeline_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("admin", "editor")),
):
    pipeline = _get_pipeline(db, pipeline_id)
    _audit(db, user, "pipeline.delete", "pipeline", pipeline.id)
    db.delete(pipeline)
    db.commit()
    return None
