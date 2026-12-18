"""transform.union — stack N inputs (dynamic ports in1..inN)."""

from __future__ import annotations

from typing import Any, Dict, List

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register


def _ordered(inputs: Dict[str, Any]) -> List[Any]:
    def key(item):
        port = item[0]
        digits = "".join(ch for ch in port if ch.isdigit())
        return (int(digits) if digits else 0, port)

    return [df for _, df in sorted(inputs.items(), key=key)]


@register("transform.union")
class UnionNode(BaseNode):
    category = "transform"
    title = "Union"
    description = "Gabung N input (in1, in2, ...) menjadi satu."
    inputs = ["in1", "in2"]
    outputs = ["out"]
    dynamic_inputs = True
    config_schema = {
        "type": "object",
        "properties": {
            "mode": {"type": "string", "enum": ["by_name", "position"], "default": "by_name", "title": "Union mode"},
            "allow_missing_columns": {"type": "boolean", "default": True, "title": "Allow missing columns (by_name)"},
        },
    }

    def output_schema(self, input_schemas, config):
        ordered = sorted(input_schemas.items(), key=lambda kv: kv[0])
        for _, schema in ordered:
            if schema:
                return {"out": schema}
        return {"out": None}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        frames = _ordered(inputs)
        if len(frames) < 2:
            raise NodeExecutionError("transform.union needs at least 2 inputs")
        mode = config.get("mode", "by_name")
        out = frames[0]
        for df in frames[1:]:
            out = out.unionByName(df, allowMissingColumns=bool(config.get("allow_missing_columns", True))) if mode == "by_name" else out.union(df)
        return {"out": out}
