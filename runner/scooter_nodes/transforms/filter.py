"""transform.filter — filter rows with a Spark SQL boolean expression."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.helpers import safe_expression
from scooter_nodes.registry import register


@register("transform.filter")
class FilterNode(BaseNode):
    category = "transform"
    title = "Filter"
    description = "Filter baris berdasarkan kondisi Spark SQL, mis. status = 'COMPLETED'."
    inputs = ["in"]
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "required": ["condition"],
        "properties": {
            "condition": {
                "type": "string",
                "title": "Condition (Spark SQL)",
                "default": "1 = 1",
                "description": "Contoh: amount > 100 AND status = 'COMPLETED'",
            }
        },
    }

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        cond = safe_expression(config["condition"], "condition")
        try:
            return {"out": inputs["in"].filter(cond)}
        except Exception as exc:  # noqa: BLE001
            raise NodeExecutionError(f"filter failed: {exc}") from exc
