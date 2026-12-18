"""transform.sort — order rows."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register


@register("transform.sort")
class SortNode(BaseNode):
    category = "transform"
    title = "Sort"
    description = "Urutkan baris berdasarkan satu atau beberapa kolom."
    inputs = ["in"]
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "required": ["order_by"],
        "properties": {
            "order_by": {
                "type": "array",
                "title": "Order by",
                "minItems": 1,
                "items": {
                    "type": "object",
                    "required": ["column"],
                    "properties": {
                        "column": {"type": "string", "title": "Column", "x-column": True},
                        "direction": {"type": "string", "enum": ["asc", "desc"], "default": "asc", "title": "Direction"},
                    },
                },
            }
        },
    }

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        from pyspark.sql import functions as F

        df = inputs["in"]
        cols = []
        for spec in config.get("order_by") or []:
            c = spec.get("column")
            if c not in df.columns:
                raise NodeExecutionError(f"sort: column '{c}' not found")
            cols.append(F.col(c).asc() if spec.get("direction", "asc") == "asc" else F.col(c).desc())
        if not cols:
            raise NodeExecutionError("transform.sort needs at least one column")
        return {"out": df.orderBy(*cols)}
