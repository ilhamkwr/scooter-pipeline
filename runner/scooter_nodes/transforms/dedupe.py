"""transform.dedupe — drop duplicates by key with ordering rule."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register


@register("transform.dedupe")
class DedupeNode(BaseNode):
    category = "transform"
    title = "Dedupe"
    description = "Hapus duplikat berdasarkan key. Simpan first/last menurut ordering."
    inputs = ["in"]
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "required": ["keys"],
        "properties": {
            "keys": {
                "type": "array",
                "title": "Key columns",
                "minItems": 1,
                "items": {"type": "string", "x-column": True},
            },
            "order_by": {
                "type": "array",
                "title": "Order by (choose first/last)",
                "items": {
                    "type": "object",
                    "required": ["column"],
                    "properties": {
                        "column": {"type": "string", "title": "Column", "x-column": True},
                        "direction": {"type": "string", "enum": ["asc", "desc"], "default": "desc", "title": "Direction"},
                    },
                },
            },
            "keep": {"type": "string", "enum": ["first", "last"], "default": "first", "title": "Keep"},
        },
    }

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        from pyspark.sql import Window
        from pyspark.sql import functions as F

        df = inputs["in"]
        keys = config.get("keys") or []
        missing = [k for k in keys if k not in df.columns]
        if missing:
            raise NodeExecutionError(f"dedupe: key columns not found: {missing}")
        if not keys:
            return {"out": df.dropDuplicates()}
        if not config.get("order_by"):
            return {"out": df.dropDuplicates(keys)}

        keep_last = config.get("keep", "first") == "last"
        order_cols = []
        for spec in config.get("order_by") or []:
            c = spec.get("column")
            if c not in df.columns:
                raise NodeExecutionError(f"dedupe: order column '{c}' not found")
            direction = spec.get("direction", "desc")
            order_cols.append(F.col(c).asc() if direction == "asc" else F.col(c).desc())
        w = Window.partitionBy(*keys).orderBy(*order_cols)
        w_all = Window.partitionBy(*keys)
        df = df.withColumn("_scooter_rn", F.row_number().over(w)).withColumn("_scooter_cnt", F.count("*").over(w_all))
        keep = F.col("_scooter_rn") == 1 if not keep_last else F.col("_scooter_rn") == F.col("_scooter_cnt")
        return {"out": df.filter(keep).drop("_scooter_rn", "_scooter_cnt")}
