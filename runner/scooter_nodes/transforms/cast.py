"""transform.cast — change column data types."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register
from scooter_nodes.schema import col

CAST_TYPES = ["string", "integer", "long", "double", "decimal(18,2)", "boolean", "date", "timestamp", "float"]


@register("transform.cast")
class CastNode(BaseNode):
    category = "transform"
    title = "Cast Types"
    description = "Ubah tipe data kolom."
    inputs = ["in"]
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "required": ["casts"],
        "properties": {
            "casts": {
                "type": "array",
                "title": "Casts",
                "minItems": 1,
                "items": {
                    "type": "object",
                    "required": ["column", "type"],
                    "properties": {
                        "column": {"type": "string", "title": "Column", "x-column": True},
                        "type": {"type": "string", "title": "Type", "enum": CAST_TYPES},
                    },
                },
            }
        },
    }

    def output_schema(self, input_schemas, config):
        src = input_schemas.get("in")
        if src is None:
            return {"out": None}
        casts = {c["column"]: c["type"] for c in config.get("casts") or [] if c.get("column")}
        return {"out": [col(c["name"], casts.get(c["name"], c["type"]), True) for c in src]}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        df = inputs["in"]
        for spec in config.get("casts") or []:
            column = spec.get("column")
            dtype = spec.get("type")
            if column not in df.columns:
                raise NodeExecutionError(f"cast: column '{column}' not found")
            if dtype not in CAST_TYPES:
                raise NodeExecutionError(f"cast: unsupported type '{dtype}'")
            df = df.withColumn(column, df[column].cast(dtype))
        return {"out": df}
