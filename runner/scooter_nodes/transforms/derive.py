"""transform.derive — add computed columns from Spark SQL expressions."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.helpers import quote_ident, safe_expression
from scooter_nodes.registry import register
from scooter_nodes.schema import col


@register("transform.derive")
class DeriveNode(BaseNode):
    category = "transform"
    title = "Derive Column"
    description = "Tambah kolom baru dari ekspresi Spark SQL."
    inputs = ["in"]
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "required": ["columns"],
        "properties": {
            "columns": {
                "type": "array",
                "title": "Derived columns",
                "minItems": 1,
                "items": {
                    "type": "object",
                    "required": ["name", "expression"],
                    "properties": {
                        "name": {"type": "string", "title": "New column"},
                        "expression": {"type": "string", "title": "Expression", "examples": ["amount * 1.1", "upper(region)"]},
                    },
                },
            }
        },
    }

    def output_schema(self, input_schemas, config):
        src = input_schemas.get("in")
        if src is None:
            return {"out": None}
        out = [dict(c) for c in src]
        existing = {c["name"] for c in out}
        for spec in config.get("columns") or []:
            name = spec.get("name")
            if not name:
                continue
            if name in existing:
                out = [c for c in out if c["name"] != name]
                out.append(col(name, "unknown"))
            else:
                out.append(col(name, "unknown"))
                existing.add(name)
        return {"out": out}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        from pyspark.sql import functions as F

        df = inputs["in"]
        specs = config.get("columns") or []
        if not specs:
            raise NodeExecutionError("transform.derive needs at least one column spec")
        for i, spec in enumerate(specs):
            name = spec.get("name") or f"derived_{i + 1}"
            expr = safe_expression(spec.get("expression"), "expression")
            try:
                df = df.withColumn(name, F.expr(expr))
            except Exception as exc:  # noqa: BLE001
                raise NodeExecutionError(f"derive column '{name}' failed: {exc}") from exc
        return {"out": df}
