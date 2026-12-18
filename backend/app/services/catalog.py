"""Node catalog access (shared scooter_nodes package)."""

from __future__ import annotations

import os
import sys
from typing import Any

_RUNNER_DIR = os.environ.get("SCOOTER_RUNNER_DIR") or "/opt/runner"


def ensure_runner_on_path() -> None:
    if os.path.isdir(_RUNNER_DIR) and _RUNNER_DIR not in sys.path:
        sys.path.insert(0, _RUNNER_DIR)


def runner_dir() -> str:
    ensure_runner_on_path()
    return _RUNNER_DIR


def node_runner_path() -> str:
    ensure_runner_on_path()
    return os.path.join(_RUNNER_DIR, "node_runner.py")


def catalog() -> list[dict]:
    ensure_runner_on_path()
    from scooter_nodes.registry import catalog as node_catalog

    return node_catalog()


def catalog_index() -> dict[str, dict]:
    return {entry["type"]: entry for entry in catalog()}


def node_config_schema(node_type: str) -> dict | None:
    ensure_runner_on_path()
    from scooter_nodes.registry import get_node_class

    try:
        return get_node_class(node_type).config_schema
    except KeyError:
        return None


def node_exists(node_type: str) -> bool:
    ensure_runner_on_path()
    from scooter_nodes.registry import registered_types

    return node_type in registered_types()
