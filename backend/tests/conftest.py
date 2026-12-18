"""Shared test fixtures: isolated SQLite DB + local storage, real Spark execution."""

from __future__ import annotations

import os
import sys
import tempfile
from pathlib import Path

import pytest

BACKEND_DIR = Path(__file__).resolve().parents[1]
REPO_DIR = BACKEND_DIR.parent
RUNNER_DIR = REPO_DIR / "runner"

for path in (str(BACKEND_DIR), str(RUNNER_DIR)):
    if path not in sys.path:
        sys.path.insert(0, path)

_TMP = Path(tempfile.mkdtemp(prefix="scooter-tests-"))
os.environ.setdefault("DATABASE_URL", f"sqlite:///{_TMP / 'test.db'}")
os.environ.setdefault("STORAGE_ROOT", f"file://{_TMP / 'storage'}")
os.environ.setdefault("EXECUTION_BACKEND", "local")
os.environ.setdefault("SECRET_KEY", "test-secret-key-not-for-production")
os.environ.setdefault("ADMIN_EMAIL", "admin@example.com")
os.environ.setdefault("ADMIN_PASSWORD", "admin12345")
os.environ.setdefault("SCOOTER_RUNNER_DIR", str(RUNNER_DIR))
os.environ.setdefault("NODE_TIMEOUT_SECONDS", "600")
os.environ.setdefault("SPARK_MASTER", "local[2]")
os.environ.setdefault("CORS_ORIGINS", "http://localhost:3000")

from app.core.db import Base, SessionLocal, engine  # noqa: E402
from app.main import app  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402


@pytest.fixture()
def client():
    with TestClient(app) as c:
        yield c


@pytest.fixture(autouse=True)
def clean_db():
    Base.metadata.drop_all(bind=engine)
    Base.metadata.create_all(bind=engine)
    yield
    Base.metadata.drop_all(bind=engine)


@pytest.fixture()
def admin(client) -> dict[str, str]:
    resp = client.post(
        "/api/auth/login",
        json={"email": "admin@example.com", "password": "admin12345"},
    )
    assert resp.status_code == 200, resp.text
    token = resp.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}


@pytest.fixture()
def viewer(client):
    from app.core.db import SessionLocal
    from app.core.security import hash_password
    from app.models import User

    db = SessionLocal()
    try:
        user = User(email="viewer@example.com", password_hash=hash_password("viewer12345"), name="Viewer", role="viewer")
        db.add(user)
        db.commit()
    finally:
        db.close()
    resp = client.post("/api/auth/login", json={"email": "viewer@example.com", "password": "viewer12345"})
    token = resp.json()["access_token"]
    return {"Authorization": f"Bearer {token}"}
