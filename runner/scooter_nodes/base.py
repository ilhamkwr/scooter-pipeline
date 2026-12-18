"""BaseNode contract + config validation (JSON Schema)."""

from __future__ import annotations

from typing import Any, ClassVar, Dict, List, Optional, TYPE_CHECKING

if TYPE_CHECKING:  # pragma: no cover
    from pyspark.sql import DataFrame, SparkSession

    from scooter_nodes.context import RunContext
    from scooter_nodes.schema import Schema


class NodeError(Exception):
    """Base class for all node failures."""


class ConfigError(NodeError):
    """User-supplied node config is invalid."""


class NodeExecutionError(NodeError):
    """Node failed while executing."""


def validate_config(schema: Dict[str, Any], config: Dict[str, Any]) -> List[str]:
    """Validate ``config`` against a JSON Schema, returning human-readable errors."""
    from jsonschema import Draft202012Validator

    validator = Draft202012Validator(schema)
    errors = []
    for err in sorted(validator.iter_errors(config or {}), key=lambda e: list(e.absolute_path)):
        path = ".".join(str(p) for p in err.absolute_path) or "(root)"
        errors.append(f"{path}: {err.message}")
    return errors


class BaseNode:
    """One pipeline node type.

    Subclasses declare metadata + ``config_schema`` and implement ``run``.
    Everything here must stay importable without pyspark (the API imports the
    catalog to validate specs).
    """

    type: ClassVar[str] = ""
    category: ClassVar[str] = ""
    title: ClassVar[str] = ""
    description: ClassVar[str] = ""
    inputs: ClassVar[List[str]] = ["in"]
    outputs: ClassVar[List[str]] = ["out"]
    dynamic_inputs: ClassVar[bool] = False
    config_schema: ClassVar[Dict[str, Any]] = {"type": "object", "properties": {}}

    # ── execution ───────────────────────────────────────────────────────
    def run(self, spark: "SparkSession", inputs: Dict[str, "DataFrame"], config: Dict[str, Any], ctx: "RunContext") -> Dict[str, "DataFrame"]:
        raise NotImplementedError

    # ── schema propagation (static analysis in the API) ────────────────
    def output_schema(self, input_schemas: Dict[str, Optional["Schema"]], config: Dict[str, Any]) -> Dict[str, Optional["Schema"]]:
        src = None
        if self.inputs:
            src = input_schemas.get(self.inputs[0])
        return {port: src for port in self.outputs}

    # ── config helpers ──────────────────────────────────────────────────
    def validate(self, config: Dict[str, Any]) -> None:
        errors = validate_config(self.config_schema, config)
        if errors:
            raise ConfigError(f"{self.type}: " + "; ".join(errors))

    @classmethod
    def catalog_entry(cls) -> Dict[str, Any]:
        return {
            "type": cls.type,
            "category": cls.category,
            "title": cls.title,
            "description": cls.description,
            "inputs": cls.inputs,
            "outputs": cls.outputs,
            "dynamic_inputs": cls.dynamic_inputs,
            "config_schema": cls.config_schema,
        }
