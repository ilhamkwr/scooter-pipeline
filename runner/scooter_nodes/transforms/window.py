"""transform.window — window functions (row_number, rank, lag, lead, running sum/avg)."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register
from scooter_nodes.schema import col

WINDOW_FNS = ["row_number", "rank", "dense_rank", "lag", "lead", "sum_running", "avg_running", "count_running"]


@register("transform.window")
class WindowNode(BaseNode):
    category = "transform"
    title = "Window Function"
    description = "Row number, rank, lag/lead, running sum/avg/count per partisi."
    inputs = ["in"]
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "required": ["functions"],
        "properties": {
            "partition_by": {
                "type": "array",
                "title": "Partition by",
                "items": {"type": "string", "x-column": True},
            },
            "order_by": {
                "type": "array",
                "title": "Order by",
                "items": {
                    "type": "object",
                    "required": ["column"],
                    "properties": {
                        "column": {"type": "string", "title": "Column", "x-column": True},
                        "direction": {"type": "string", "enum": ["asc", "desc"], "default": "asc", "title": "Direction"},
                    },
                },
            },
            "functions": {
                "type": "array",
                "title": "Window functions",
                "minItems": 1,
                "items": {
                    "type": "object",
                    "required": ["fn", "alias"],
                    "properties": {
                        "fn": {"type": "string", "enum": WINDOW_FNS, "title": "Function", "default": "row_number"},
                        "column": {"type": "string", "title": "Column (lag/lead/running)", "x-column": True},
                        "alias": {"type": "string", "title": "Alias"},
                        "offset": {"type": "integer", "title": "Offset (lag/lead)", "default": 1},
                        "default": {"type": "string", "title": "Default value (lag/lead)"},
                    },
                },
            },
        },
    }

    def output_schema(self, input_schemas, config):
        src = input_schemas.get("in")
        if src is None:
            return {"out": None}
        out = [dict(c) for c in src]
        for fn in config.get("functions") or []:
            alias = fn.get("alias") or fn.get("fn")
            out.append(col(alias, "bigint" if fn.get("fn") in ("row_number", "rank", "dense_rank", "count_running") else "double"))
        return {"out": out}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        df = inputs["in"]
        part = config.get("partition_by") or []
        order = []
        for spec in config.get("order_by") or []:
            c = spec.get("column")
            if c not in df.columns:
                raise NodeExecutionError(f"window: order column '{c}' not found")
            order.append(F.col(c).asc() if spec.get("direction", "asc") == "asc" else F.col(c).desc())
        for p in part:
            if p not in df.columns:
                raise NodeExecutionError(f"window: partition column '{p}' not found")

        base = Window.partitionBy(*part).orderBy(*order) if order else Window.partitionBy(*part)
        running = base.rowsBetween(Window.unboundedPreceding, Window.currentRow)
        for spec in config.get("functions") or []:
            fn = spec.get("fn")
            alias = spec.get("alias") or fn
            column = spec.get("column")
            if fn not in WINDOW_FNS:
                raise NodeExecutionError(f"window: unsupported function '{fn}'")
            if fn in ("row_number", "rank", "dense_rank"):
                expr = getattr(F, fn)().over(base)
            elif fn in ("lag", "lead"):
                if column not in df.columns:
                    raise NodeExecutionError(f"window: column '{column}' not found")
                offset = int(spec.get("offset", 1))
                default = spec.get("default")
                if default not in (None, ""):
                    expr = getattr(F, fn)(F.col(column), offset, default).over(base)
                else:
                    expr = getattr(F, fn)(F.col(column), offset).over(base)
            else:  # running aggregates
                if column not in df.columns:
                    raise NodeExecutionError(f"window: column '{column}' not found")
                fn_name = {"sum_running": "sum", "avg_running": "avg", "count_running": "count"}[fn]
                expr = getattr(F, fn_name)(F.col(column)).over(running)
            df = df.withColumn(alias, expr)
        return {"out": df}
