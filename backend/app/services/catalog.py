"""Node catalog access (shared scooter_nodes package)."""

from __future__ import annotations

import os
import pathlib
import sys
from typing import Any

_env_runner = os.environ.get("SCOOTER_RUNNER_DIR")
if _env_runner:
    _RUNNER_DIR: str = _env_runner
else:
    # In Docker the runner lives at /opt/runner; from a checkout it sits next
    # to the backend. Fall back to the repo layout so a plain `uvicorn` works.
    _candidate = "/opt/runner"
    _RUNNER_DIR = _candidate if os.path.isfile(os.path.join(_candidate, "node_runner.py")) else str(
        pathlib.Path(__file__).resolve().parents[3] / "runner"
    )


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
