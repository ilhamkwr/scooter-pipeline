"""Static schema propagation: sources (unknown) -> transforms (known when all inputs known)."""

from __future__ import annotations

import os
import sys
from typing import Any

_RUNNER_DIR = os.environ.get("SCOOTER_RUNNER_DIR") or "/opt/runner"


def _ensure() -> None:
    if os.path.isdir(_RUNNER_DIR) and _RUNNER_DIR not in sys.path:
        sys.path.insert(0, _RUNNER_DIR)


def propagate(spec: dict, index: dict[str, dict]) -> dict[str, list | None]:
    """Return mapping node_id -> column schema (or None when unknown)."""
    _ensure()
    from scooter_nodes.registry import get_node_class
    from scooter_nodes.runner import topological_order

    nodes = {n["id"]: n for n in spec.get("nodes", [])}
    order = topological_order(spec)
    schemas: dict[str, list | None] = {}

    for nid in order:
        node = nodes[nid]
        entry = index.get(node["type"])
        if entry is None:
            schemas[nid] = None
            continue
        input_schemas: dict[str, list | None] = {}
        for edge in spec.get("edges", []):
            if edge.get("target") == nid:
                input_schemas[edge.get("target_port", "in")] = schemas.get(edge.get("source"))
        if any(v is None for v in input_schemas.values()) and input_schemas:
            schemas[nid] = None
            continue
        cls = get_node_class(node["type"])
        try:
            outputs = cls().output_schema(input_schemas, node.get("config") or {})
        except Exception:  # noqa: BLE001
            outputs = {port: None for port in entry.get("outputs", [])}
        schemas[nid] = outputs.get("out")
    return schemas
