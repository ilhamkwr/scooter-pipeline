"""Connection CRUD + test connection."""

from __future__ import annotations

from fastapi import APIRouter, Depends, HTTPException
from pydantic import BaseModel, Field
from sqlalchemy.orm import Session

from app.core.db import get_db
from app.core.security import require_roles
from app.models import User
from app.services import connections as svc

router = APIRouter(prefix="/api/connections", tags=["connections"])


class ConnectionIn(BaseModel):
    name: str
    kind: str = "postgres"
    driver: str = "postgresql"
    host: str | None = None
    port: int | None = None
    database: str | None = None
    user: str | None = None
    password: str | None = None
    config: dict = Field(default_factory=dict)


class ConnectionOut(BaseModel):
    id: str
    name: str
    kind: str
    driver: str
    host: str | None = None
    port: int | None = None
    database: str | None = None
    user: str | None = None
    has_password: bool = False
    config: dict = Field(default_factory=dict)


def _out(row) -> ConnectionOut:
    return ConnectionOut(
        id=row.id,
        name=row.name,
        kind=row.kind,
        driver=row.driver,
        host=row.host,
        port=row.port,
        database=row.database,
        user=row.user,
        has_password=bool(row.secret_encrypted),
        config=row.config or {},
    )


@router.get("", response_model=list[ConnectionOut])
def list_connections(db: Session = Depends(get_db), user: User = Depends(require_roles("viewer", "editor", "admin"))):
    return [_out(r) for r in svc.list_all(db)]


@router.post("", response_model=ConnectionOut, status_code=201)
def create_connection(
    payload: ConnectionIn,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("editor", "admin")),
):
    row = svc.create(db, payload.model_dump())
    return _out(row)


@router.get("/{connection_id}", response_model=ConnectionOut)
def get_connection(
    connection_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("viewer", "editor", "admin")),
):
    row = svc.get(db, connection_id)
    if row is None:
        raise HTTPException(status_code=404, detail="connection not found")
    return _out(row)


@router.patch("/{connection_id}", response_model=ConnectionOut)
def update_connection(
    connection_id: str,
    payload: dict,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("editor", "admin")),
):
    row = svc.get(db, connection_id)
    if row is None:
        raise HTTPException(status_code=404, detail="connection not found")
    allowed = {"name", "kind", "driver", "host", "port", "database", "user", "config", "password"}
    svc.update(db, row, {k: v for k, v in payload.items() if k in allowed})
    return _out(row)


@router.delete("/{connection_id}", status_code=204)
def delete_connection(
    connection_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("editor", "admin")),
):
    row = svc.get(db, connection_id)
    if row is None:
        raise HTTPException(status_code=404, detail="connection not found")
    svc.delete(db, row)
    return None


@router.post("/{connection_id}/test")
def test_connection(
    connection_id: str,
    db: Session = Depends(get_db),
    user: User = Depends(require_roles("editor", "admin")),
):
    """Verify connectivity (PostgreSQL implemented; other drivers report unsupported)."""
    row = svc.get(db, connection_id)
    if row is None:
        raise HTTPException(status_code=404, detail="connection not found")
    resolved = svc.resolve_row(row)
    driver = (resolved.get("driver") or "postgresql").lower()
    if driver in ("postgres", "postgresql"):
        try:
            import psycopg

            with psycopg.connect(
                host=resolved.get("host") or "localhost",
                port=int(resolved.get("port") or 5432),
                dbname=resolved.get("database") or "",
                user=resolved.get("user") or "",
                password=resolved.get("password") or "",
                connect_timeout=5,
            ) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT version()")
                    version = cur.fetchone()[0]
            return {"ok": True, "message": "connection ok", "server_version": version[:120]}
        except Exception as exc:  # noqa: BLE001
            return {"ok": False, "message": f"{type(exc).__name__}: {exc}"}
    if driver in ("mysql", "mssql", "sqlserver", "oracle"):
        return {
            "ok": False,
            "message": f"driver '{driver}' not wired for the test endpoint yet (node runtime supports it)",
        }
    return {"ok": False, "message": f"unknown driver '{driver}'"}
