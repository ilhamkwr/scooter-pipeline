"""transform.join — join two inputs (inner / left / right / full / anti / semi)."""

from __future__ import annotations

from typing import Any, Dict, List

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.helpers import safe_expression
from scooter_nodes.registry import register
from scooter_nodes.schema import col


@register("transform.join")
class JoinNode(BaseNode):
    category = "transform"
    title = "Join"
    description = "Gabungkan dua input. Pakai 'on' (pasangan kolom) atau 'condition' (ekspresi SQL)."
    inputs = ["left", "right"]
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "required": ["how"],
        "properties": {
            "how": {
                "type": "string",
                "title": "Join type",
                "enum": ["inner", "left", "right", "full", "left_semi", "left_anti"],
                "default": "inner",
            },
            "on": {
                "type": "array",
                "title": "Join keys",
                "description": "Pasangan kolom kiri/kanan. Mis. order_id = order_id.",
                "items": {
                    "type": "object",
                    "required": ["left", "right"],
                    "properties": {
                        "left": {"type": "string", "title": "Left column", "x-column": "left"},
                        "right": {"type": "string", "title": "Right column", "x-column": "right"},
                    },
                },
            },
            "condition": {
                "type": "string",
                "title": "Custom condition",
                "description": "Alternatif 'on', mis. l.id = r.id AND l.day = r.day",
            },
        },
    }

    def output_schema(self, input_schemas, config):
        left = input_schemas.get("left")
        right = input_schemas.get("right")
        how = config.get("how", "inner")
        if how in ("left_semi", "left_anti"):
            return {"out": left}
        if left is None or right is None:
            return {"out": None}
        keys = {p.get("right") for p in config.get("on") or []}
        left_names = {c["name"] for c in left}
        out = [dict(c) for c in left]
        for c in right:
            if c["name"] in keys and c["name"] in left_names:
                continue
            name = f"{c['name']}_right" if c["name"] in left_names else c["name"]
            out.append(col(name, c["type"], True))
        return {"out": out}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        from pyspark.sql import functions as F

        left = inputs["left"]
        right = inputs["right"]
        how = config.get("how", "inner")
        if how not in ("inner", "left", "right", "full", "left_semi", "left_anti"):
            raise NodeExecutionError(f"unsupported join type '{how}'")

        condition = config.get("condition")
        pairs: List[dict] = config.get("on") or []
        if condition:
            return {"out": left.join(right, F.expr(safe_expression(condition, "condition")), how)}

        if not pairs:
            if how == "inner":
                raise NodeExecutionError("transform.join needs 'on' or 'condition'")
            return {"out": left.join(right)}

        right_keys = [p["right"] for p in pairs if p.get("right")]
        same_name = all(p["left"] == p["right"] for p in pairs)
        if same_name:
            # Spark equi-joins on identical column names and keeps one copy,
            # so do not drop the keys first (that would make them unresolvable).
            return {"out": left.join(right, [p["left"] for p in pairs], how)}

        # different names: rename colliding right columns, join on expression, drop right keys afterwards
        left_names = set(left.columns)
        for c in list(right.columns):
            if c in left_names and c not in right_keys:
                right = right.withColumnRenamed(c, f"{c}_right")
        cond = None
        for p in pairs:
            lcol, rcol = p.get("left"), p.get("right")
            if lcol not in left.columns:
                raise NodeExecutionError(f"join: left column '{lcol}' not found")
            if rcol not in right.columns:
                raise NodeExecutionError(f"join: right column '{rcol}' not found")
            eq = left[lcol] == right[rcol]
            cond = eq if cond is None else cond & eq
        df = left.join(right, cond, how)
        if how not in ("left_semi", "left_anti"):
            to_drop = [p["right"] for p in pairs if p.get("right") and p["left"] != p["right"] and p["right"] in df.columns]
            if to_drop:
                df = df.drop(*to_drop)
        return {"out": df}
