"""Internal endpoints used by the node runner (service token)."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Header, HTTPException
from sqlalchemy.orm import Session

from app.core.config import get_settings
from app.core.db import get_db
from app.models import Connection
from app.services import connections as svc

router = APIRouter(prefix="/api/internal", tags=["internal"])


def require_service_token(x_service_token: str | None = Header(default=None)) -> None:
    settings = get_settings()
    if settings.service_token and x_service_token != settings.service_token:
        raise HTTPException(status_code=403, detail="invalid service token")


@router.get("/connections/{connection_id}")
def internal_connection(
    connection_id: str,
    db: Session = Depends(get_db),
    _=Depends(require_service_token),
):
    row = db.get(Connection, connection_id)
    if row is None:
        raise HTTPException(status_code=404, detail="connection not found")
    return svc.resolve_row(row)
