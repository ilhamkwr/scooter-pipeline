"""quality.profile — compute column statistics and store them in node metadata."""

from __future__ import annotations

from typing import Any, Dict, List

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register
from scooter_nodes.schema import numeric


def _primitive(v: Any) -> Any:
    if v is None or isinstance(v, (str, int, bool)):
        return v
    if isinstance(v, float):
        return round(v, 6)
    try:
        return round(float(v), 6)
    except Exception:  # noqa: BLE001
        return str(v)


@register("quality.profile")
class ProfileNode(BaseNode):
    category = "quality"
    title = "Profile"
    description = "Hitung statistik kolom (null, distinct, min, max, mean, top values) untuk metadata."
    inputs = ["in"]
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "properties": {
            "columns": {
                "type": "array",
                "title": "Columns (kosong = semua)",
                "items": {"type": "string", "x-column": True},
            },
            "top_n": {"type": "integer", "title": "Top values", "default": 5, "minimum": 1, "maximum": 50},
        },
    }

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        from pyspark.sql import functions as F

        df = inputs["in"]
        columns = config.get("columns") or df.columns
        missing = [c for c in columns if c not in df.columns]
        if missing:
            raise NodeExecutionError(f"profile: columns not found: {missing}")
        top_n = int(config.get("top_n", 5))
        total = int(df.count())
        type_by_name = {f.name: f.dataType.simpleString() for f in df.schema.fields}
        profiles: List[Dict[str, Any]] = []
        for name in columns:
            dtype = type_by_name.get(name, "unknown")
            aggregations = [
                F.count(F.col(name)).alias("non_null"),
                F.countDistinct(F.col(name)).alias("distinct"),
                F.min(F.col(name)).alias("min"),
                F.max(F.col(name)).alias("max"),
            ]
            is_num = numeric(dtype)
            if is_num:
                aggregations += [F.avg(F.col(name)).alias("mean"), F.stddev(F.col(name)).alias("stddev")]
            row = df.agg(*aggregations).collect()[0].asDict()
            entry: Dict[str, Any] = {
                "column": name,
                "type": dtype,
                "rows": total,
                "nulls": total - int(row.get("non_null") or 0),
                "distinct": int(row.get("distinct") or 0),
                "min": _primitive(row.get("min")),
                "max": _primitive(row.get("max")),
            }
            if is_num:
                entry["mean"] = _primitive(row.get("mean"))
                entry["stddev"] = _primitive(row.get("stddev"))
            else:
                top_rows = df.groupBy(name).count().orderBy(F.col("count").desc(), F.col(name).asc_nulls_last()).limit(top_n).collect()
                entry["top_values"] = [{"value": _primitive(r[0]), "count": int(r[1])} for r in top_rows]
            profiles.append(entry)
        ctx.metrics["profile"] = profiles
        return {"out": df}
