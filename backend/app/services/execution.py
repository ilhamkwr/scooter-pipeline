"""Local execution backend: every node is a separate Spark job (node_runner subprocess).

Each node writes its output Parquet + _meta.json under
<storage_root>/runs/<pipeline_id>/<run_id>/<node_id>/<port>/ so the UI can show
per-node rows/schema/logs and so a single node can be retried or debugged alone.
"""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tempfile
from typing import Any

from scooter_nodes.storage import Storage

from app.services.catalog import node_runner_path


class NodeRunError(RuntimeError):
    pass


def _needs_external_jars(spec: dict) -> bool:
    jar_types = {"source.jdbc", "sink.jdbc", "source.delta", "sink.delta"}
    return any(n.get("type") in jar_types for n in spec.get("nodes", []))


def run_node(
    *,
    spec: dict,
    inputs: dict[str, str],
    output_dir: str,
    run_context: dict,
    connections: dict[str, dict],
    python: str,
    master: str,
    no_packages: bool,
    timeout: int,
    storage_root: str,
) -> tuple[dict, str]:
    """Run one node as a Spark job and return (meta, combined_log)."""
    storage = Storage(storage_root)
    cmd = [
        python,
        node_runner_path(),
        "run",
        "--node-spec",
        json.dumps(spec),
        "--inputs",
        json.dumps(inputs),
        "--output",
        output_dir,
        "--run-context",
        json.dumps(run_context),
        "--spark-master",
        master,
    ]
    conn_path = None
    if connections:
        with tempfile.NamedTemporaryFile("w", suffix=".json", delete=False) as fh:
            json.dump(connections, fh)
            conn_path = fh.name
        cmd += ["--connections-file", conn_path]
    if no_packages:
        cmd.append("--no-packages")
    try:
        proc = subprocess.run(cmd, capture_output=True, text=True, timeout=timeout)
    except subprocess.TimeoutExpired as exc:
        raise NodeRunError(f"node '{spec.get('id')}' exceeded {timeout}s") from exc
    finally:
        if conn_path:
            try:
                os.unlink(conn_path)
            except OSError:
                pass
    log = (proc.stdout or "") + (proc.stderr or "")
    meta = storage.read_json(storage.join(output_dir, "_meta.json"), default={})
    if proc.returncode != 0 and not meta:
        raise NodeRunError(f"node '{spec.get('id')}' failed: {log[-2000:]}")
    return meta, log[-8000:]


def run_pipeline_local(
    *,
    spec: dict,
    run_id: str,
    pipeline_id: str,
    storage_root: str,
    connections: dict[str, dict],
    python: str | None = None,
    master: str = "local[2]",
    no_packages: bool | None = None,
    timeout: int = 1800,
    on_node=None,
) -> dict:
    """Execute all nodes in topological order. Returns the final run status dict."""
    from app.services.runner_utils import topological_order

    python = python or sys.executable
    if no_packages is None:
        no_packages = not _needs_external_jars(spec)
    storage = Storage(storage_root)
    run_dir = storage.join(storage_root, "runs", pipeline_id, run_id)
    if not storage.is_s3(run_dir):
        os.makedirs(run_dir, exist_ok=True)

    results: dict[str, dict] = {}
    logs: dict[str, str] = {}
    order = topological_order(spec)
    node_by_id = {n["id"]: n for n in spec.get("nodes", [])}

    for nid in order:
        node = node_by_id[nid]
        inputs = {}
        for edge in spec.get("edges", []):
            if edge.get("target") == nid:
                inputs[edge.get("target_port", "in")] = storage.join(
                    run_dir, edge.get("source"), edge.get("source_port", "out")
                )
        output_dir = storage.join(run_dir, nid)
        run_context = {"pipeline_id": pipeline_id, "run_id": run_id, "node_id": nid}
        meta, log = run_node(
            spec=node,
            inputs=inputs,
            output_dir=output_dir,
            run_context=run_context,
            connections=connections,
            python=python,
            master=master,
            no_packages=no_packages,
            timeout=timeout,
            storage_root=storage_root,
        )
        results[nid] = meta
        logs[nid] = log
        if on_node:
            on_node(nid, meta, log)
        if meta.get("status") != "success":
            return {
                "status": "failed",
                "failed_node": nid,
                "results": results,
                "logs": logs,
                "error": meta.get("error") or "node failed",
            }
    return {"status": "success", "results": results, "logs": logs, "failed_node": None, "error": None}
