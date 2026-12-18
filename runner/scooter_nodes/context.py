"""Run context shared between runner CLI, node handlers and backend."""

from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Any, Dict, Optional


@dataclass
class RunContext:
    pipeline_id: str = "pipeline"
    run_id: str = "run"
    node_id: str = ""
    workspace_id: str = "default"
    logical_date: Optional[str] = None
    params: Dict[str, Any] = field(default_factory=dict)
    connections: Dict[str, Dict[str, Any]] = field(default_factory=dict)
    api_url: Optional[str] = None
    service_token: Optional[str] = None
    storage_root: str = ""
    output_dir: str = ""
    watermarks: Dict[str, Any] = field(default_factory=dict)
    metrics: Dict[str, Any] = field(default_factory=dict)
    _storage: Any = field(default=None, repr=False)

    # ── construction ────────────────────────────────────────────────────
    @classmethod
    def from_dict(cls, data: Optional[Dict[str, Any]], **overrides: Any) -> "RunContext":
        data = dict(data or {})
        data.update({k: v for k, v in overrides.items() if v is not None})
        allowed = {f for f in cls.__dataclass_fields__ if not f.startswith("_")}
        payload = {k: v for k, v in data.items() if k in allowed}
        if not payload.get("storage_root"):
            payload["storage_root"] = os.environ.get("SCOOTER_STORAGE_ROOT") or os.environ.get("STORAGE_ROOT") or ""
        if not payload.get("api_url"):
            payload["api_url"] = os.environ.get("SCOOTER_API_URL") or None
        if not payload.get("service_token"):
            payload["service_token"] = os.environ.get("SERVICE_TOKEN") or os.environ.get("SCOOTER_SERVICE_TOKEN") or None
        return cls(**payload)

    # ── storage ─────────────────────────────────────────────────────────
    def storage(self):
        if self._storage is None:
            from scooter_nodes.storage import Storage

            self._storage = Storage(
                self.storage_root,
                s3_endpoint=os.environ.get("S3_ENDPOINT"),
                access_key=os.environ.get("S3_ACCESS_KEY"),
                secret_key=os.environ.get("S3_SECRET_KEY"),
                region=os.environ.get("S3_REGION"),
            )
        return self._storage

    def run_dir(self, *parts: str) -> str:
        return self.storage().join(self.storage_root, "runs", self.pipeline_id, self.run_id, *parts)

    # ── connections ─────────────────────────────────────────────────────
    def connection(self, connection_id: str) -> Dict[str, Any]:
        """Return a resolved connection dict (config + secret merged)."""
        if connection_id in self.connections:
            return self.connections[connection_id]
        if self.api_url:
            remote = self._fetch_connection(connection_id)
            if remote is not None:
                self.connections[connection_id] = remote
                return remote
        raise KeyError(f"connection '{connection_id}' is not available to the runner")

    def _fetch_connection(self, connection_id: str) -> Optional[Dict[str, Any]]:
        try:
            import requests
        except Exception:  # pragma: no cover
            return None
        headers = {}
        if self.service_token:
            headers["X-Service-Token"] = self.service_token
        try:
            r = requests.get(
                f"{self.api_url.rstrip('/')}/api/internal/connections/{connection_id}",
                headers=headers,
                timeout=15,
            )
        except Exception:
            return None
        if r.status_code != 200:
            return None
        return r.json()
