"""Thin client for the Airflow 3 public API (v2 endpoints + /auth/token)."""

from __future__ import annotations

import time
from typing import Any

import requests


class AirflowError(RuntimeError):
    pass


class AirflowClient:
    def __init__(self, base_url: str, username: str, password: str, timeout: int = 30) -> None:
        self.base_url = base_url.rstrip("/")
        self.username = username
        self.password = password
        self.timeout = timeout
        self._token: str | None = None

    # ── auth ────────────────────────────────────────────────────────────
    def token(self, force: bool = False) -> str:
        if self._token and not force:
            return self._token
        resp = requests.post(
            f"{self.base_url}/auth/token",
            json={"username": self.username, "password": self.password},
            timeout=self.timeout,
        )
        if resp.status_code != 200:
            raise AirflowError(f"airflow auth failed: {resp.status_code} {resp.text[:200]}")
        self._token = resp.json()["access_token"]
        return self._token

    # ── requests ────────────────────────────────────────────────────────
    def _request(self, method: str, path: str, **kwargs: Any) -> requests.Response:
        headers = {"Authorization": f"Bearer {self.token()}", "Accept": "application/json"}
        kwargs.setdefault("timeout", self.timeout)
        resp = requests.request(method, f"{self.base_url}/api/v2{path}", headers=headers, **kwargs)
        if resp.status_code >= 400:
            raise AirflowError(f"{method} {path} failed: {resp.status_code} {resp.text[:300]}")
        return resp

    def dag_exists(self, dag_id: str, retries: int = 30, delay: float = 2.0) -> bool:
        for attempt in range(retries):
            try:
                resp = self._request("GET", "/dags", params={"dag_ids": dag_id})
                dag_ids = {d.get("dag_id") for d in resp.json().get("dags", [])}
                if dag_id in dag_ids:
                    return True
            except AirflowError:
                pass
            time.sleep(delay)
        return False

    def trigger(self, dag_id: str, dag_run_id: str, conf: dict | None = None) -> dict:
        payload: dict[str, Any] = {"dag_id": dag_id, "dag_run_id": dag_run_id}
        if conf:
            payload["data_conf"] = conf
        resp = self._request("POST", "/dagRuns", json=payload)
        return resp.json()

    def dag_run(self, dag_run_id: str) -> dict:
        return self._request("GET", f"/dagRuns/{dag_run_id}").json()

    def task_instances(self, dag_run_id: str) -> list[dict]:
        resp = self._request("GET", f"/dagRuns/{dag_run_id}/taskInstances")
        return resp.json().get("task_instances", [])

    def task_logs(self, dag_id: str, dag_run_id: str, task_id: str, try_number: int = 0) -> str:
        resp = self._request(
            "GET",
            f"/dagRuns/{dag_run_id}/taskInstances/{task_id}/logs",
            params={"try_number": try_number},
        )
        try:
            payload = resp.json()
        except ValueError:
            return resp.text
        return payload.get("body") or payload.get("message") or resp.text


_STATE_MAP = {
    "success": "success",
    "failed": "failed",
    "up_for_retry": "failed",
    "up_for_reschedule": "pending",
    "none": "pending",
    "queued": "pending",
    "running": "running",
    "scheduled": "pending",
    "skipped": "skipped",
    "removed": "skipped",
}


def map_state(state: str | None) -> str:
    return _STATE_MAP.get((state or "").lower(), "pending")
