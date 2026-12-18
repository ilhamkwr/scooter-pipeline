"""Storage abstraction: local filesystem (``file://`` / plain path) and S3/MinIO (``s3a://``)."""

from __future__ import annotations

import json
import shutil
from pathlib import Path
from typing import Any, Dict, List, Optional
from urllib.parse import urlparse


def _is_s3(path: str) -> bool:
    return path.startswith("s3a://") or path.startswith("s3://")


def join_path(root: str, *parts: str) -> str:
    cleaned = [str(p).strip("/") for p in parts if p not in (None, "")]
    base = (root or "").rstrip("/")
    return "/".join([base, *cleaned]) if base else "/".join(cleaned)


class Storage:
    def __init__(
        self,
        root: str,
        s3_endpoint: Optional[str] = None,
        access_key: Optional[str] = None,
        secret_key: Optional[str] = None,
        region: Optional[str] = None,
    ) -> None:
        self.root = (root or "").rstrip("/")
        self.s3_endpoint = s3_endpoint
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region or "us-east-1"
        self._client = None

    # ── path helpers ────────────────────────────────────────────────────
    @staticmethod
    def join(*parts: str) -> str:
        first = parts[0]
        rest = [str(p).strip("/") for p in parts[1:] if p not in (None, "")]
        return first.rstrip("/") + ("/" + "/".join(rest) if rest else "")

    @staticmethod
    def is_s3(path: str) -> bool:
        return _is_s3(path)

    @staticmethod
    def to_local(path: str) -> Path:
        if path.startswith("file://"):
            return Path(urlparse(path).path)
        return Path(path)

    def _s3_bucket_key(self, path: str):
        parsed = urlparse(path)
        key = parsed.path.lstrip("/")
        return parsed.netloc, key

    def _s3(self):
        if self._client is None:
            import boto3

            self._client = boto3.client(
                "s3",
                endpoint_url=self.s3_endpoint,
                aws_access_key_id=self.access_key,
                aws_secret_access_key=self.secret_key,
                region_name=self.region,
            )
        return self._client

    # ── generic IO ──────────────────────────────────────────────────────
    def exists(self, path: str) -> bool:
        if self.is_s3(path):
            bucket, key = self._s3_bucket_key(path)
            try:
                self._s3().head_object(Bucket=bucket, Key=key.rstrip("/") + "/x")
            except Exception:
                pass
            resp = self._s3().list_objects_v2(Bucket=bucket, Prefix=key.rstrip("/") + "/", MaxKeys=1)
            return bool(resp.get("KeyCount"))
        return self.to_local(path).exists()

    def write_bytes(self, path: str, data: bytes) -> str:
        if self.is_s3(path):
            bucket, key = self._s3_bucket_key(path)
            self._s3().put_object(Bucket=bucket, Key=key, Body=data)
            return path
        local = self.to_local(path)
        local.parent.mkdir(parents=True, exist_ok=True)
        local.write_bytes(data)
        return path

    def read_bytes(self, path: str) -> bytes:
        if self.is_s3(path):
            bucket, key = self._s3_bucket_key(path)
            return self._s3().get_object(Bucket=bucket, Key=key)["Body"].read()
        return self.to_local(path).read_bytes()

    def write_json(self, path: str, payload: Any) -> str:
        return self.write_bytes(path, json.dumps(payload, indent=2, default=str).encode("utf-8"))

    def read_json(self, path: str, default: Any = None) -> Any:
        try:
            return json.loads(self.read_bytes(path).decode("utf-8"))
        except Exception:
            return default

    def list_dir(self, path: str) -> List[str]:
        """Return entry names directly under ``path`` (files or prefixed dirs)."""
        if self.is_s3(path):
            bucket, key = self._s3_bucket_key(path)
            prefix = key.rstrip("/") + "/"
            resp = self._s3().list_objects_v2(Bucket=bucket, Prefix=prefix, Delimiter="/")
            names = [c["Prefix"][len(prefix):].strip("/") for c in resp.get("CommonPrefixes", [])]
            names += [o["Key"][len(prefix):] for o in resp.get("Contents", []) if o["Key"] != prefix]
            return names
        local = self.to_local(path)
        if not local.exists():
            return []
        return sorted(p.name for p in local.iterdir())

    def file_size(self, path: str) -> int:
        if self.is_s3(path):
            bucket, key = self._s3_bucket_key(path)
            return int(self._s3().head_object(Bucket=bucket, Key=key)["ContentLength"])
        return self.to_local(path).stat().st_size

    def delete_prefix(self, path: str) -> None:
        if self.is_s3(path):
            bucket, key = self._s3_bucket_key(path)
            paginator = self._s3().get_paginator("list_objects_v2")
            for page in paginator.paginate(Bucket=bucket, Prefix=key.rstrip("/") + "/"):
                for obj in page.get("Contents", []):
                    self._s3().delete_object(Bucket=bucket, Key=obj["Key"])
            return
        local = self.to_local(path)
        if local.is_dir():
            shutil.rmtree(local, ignore_errors=True)
        elif local.exists():
            local.unlink()

    # ── uploads ─────────────────────────────────────────────────────────
    def upload_dir(self, workspace_id: str, file_id: str) -> str:
        return self.join(self.root, "uploads", workspace_id or "default", file_id)

    def resolve_upload(self, file_id: str, workspace_id: str = "default") -> str:
        """Return the full storage path of an uploaded file."""
        d = self.upload_dir(workspace_id, file_id)
        entries = [e for e in self.list_dir(d) if e and not e.endswith("/")]
        if not entries:
            raise FileNotFoundError(f"uploaded file '{file_id}' not found under {d}")
        return self.join(d, entries[0])

    # ── watermarks ──────────────────────────────────────────────────────
    def watermark_path(self, pipeline_id: str, node_id: str) -> str:
        return self.join(self.root, "watermarks", pipeline_id, f"{node_id}.json")

    def read_watermark(self, pipeline_id: str, node_id: str) -> Optional[Any]:
        payload = self.read_json(self.watermark_path(pipeline_id, node_id), default=None)
        if isinstance(payload, dict):
            return payload.get("value")
        return None

    def write_watermark(self, pipeline_id: str, node_id: str, value: Any, run_id: str) -> None:
        import datetime as _dt

        self.write_json(
            self.watermark_path(pipeline_id, node_id),
            {"value": value, "run_id": run_id, "updated_at": _dt.datetime.now(_dt.timezone.utc).isoformat()},
        )
