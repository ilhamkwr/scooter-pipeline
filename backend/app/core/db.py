"""SQLAlchemy engine/session and declarative base."""

from __future__ import annotations

from collections.abc import Generator

from sqlalchemy import create_engine
from sqlalchemy.orm import DeclarativeBase, Session, sessionmaker

from app.core.config import get_settings


class Base(DeclarativeBase):
    pass


def _engine_kwargs(url: str) -> dict:
    if url.startswith("sqlite"):
        return {"connect_args": {"check_same_thread": False}}
    return {}


_engine_url = get_settings().database_url
engine = create_engine(_engine_url, pool_pre_ping=True, **_engine_kwargs(_engine_url))
SessionLocal = sessionmaker(bind=engine, autoflush=False, expire_on_commit=False)


def get_db() -> Generator[Session, None, None]:
    session = SessionLocal()
    try:
        yield session
    finally:
        session.close()


def init_db() -> None:
    """Create tables (dev/quickstart). Production uses Alembic migrations."""
    import app.models  # noqa: F401  (register mappings)

    Base.metadata.create_all(bind=engine)
