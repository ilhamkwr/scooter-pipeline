"""Connection CRUD with encrypted secrets + resolved dict for runners."""

from __future__ import annotations

from typing import Any

from sqlalchemy import select
from sqlalchemy.orm import Session

from app.core.secret_store import get_secret_store
from app.models import Connection


def _encrypt(value: str | None) -> str | None:
    if value is None or value == "":
        return None
    return get_secret_store().encrypt(value)


def _decrypt(value: str | None) -> str | None:
    if not value:
        return None
    return get_secret_store().decrypt(value)


def resolve_row(row: Connection) -> dict[str, Any]:
    """Flatten a connection row into the dict format consumed by runner nodes."""
    return {
        "id": row.id,
        "name": row.name,
        "kind": row.kind,
        "driver": row.driver,
        "host": row.host,
        "port": row.port,
        "database": row.database,
        "user": row.user,
        "password": _decrypt(row.secret_encrypted),
        "config": row.config or {},
    }


def resolve_many(rows: list[Connection]) -> dict[str, dict[str, Any]]:
    return {row.id: resolve_row(row) for row in rows}


def create(db: Session, payload: dict) -> Connection:
    row = Connection(
        name=payload["name"],
        kind=payload.get("kind", "postgres"),
        driver=payload.get("driver", "postgresql"),
        host=payload.get("host"),
        port=payload.get("port"),
        database=payload.get("database"),
        user=payload.get("user"),
        config=payload.get("config") or {},
        secret_encrypted=_encrypt(payload.get("password")),
    )
    db.add(row)
    db.commit()
    db.refresh(row)
    return row


def update(db: Session, row: Connection, payload: dict) -> Connection:
    for field in ("name", "kind", "driver", "host", "port", "database", "user"):
        if field in payload:
            setattr(row, field, payload[field])
    if "config" in payload:
        row.config = payload["config"]
    if "password" in payload:
        row.secret_encrypted = _encrypt(payload.get("password"))
    db.commit()
    db.refresh(row)
    return row


def delete(db: Session, row: Connection) -> None:
    db.delete(row)
    db.commit()


def get(db: Session, connection_id: str) -> Connection | None:
    return db.get(Connection, connection_id)


def list_all(db: Session) -> list[Connection]:
    return list(db.scalars(select(Connection).order_by(Connection.name)))
