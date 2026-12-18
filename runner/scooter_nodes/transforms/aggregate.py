"""transform.aggregate — group by + aggregations."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register
from scooter_nodes.schema import col

AGG_FNS = ["sum", "avg", "min", "max", "count", "count_distinct", "first", "last", "stddev"]
_NUMERIC_RESULT = {"sum", "avg", "count", "count_distinct", "stddev"}


@register("transform.aggregate")
class AggregateNode(BaseNode):
    category = "transform"
    title = "Aggregate"
    description = "Group by dan agregasi (sum, avg, count, ...)."
    inputs = ["in"]
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "properties": {
            "group_by": {
                "type": "array",
                "title": "Group by",
                "items": {"type": "string", "x-column": True},
            },
            "aggregations": {
                "type": "array",
                "title": "Aggregations",
                "minItems": 1,
                "items": {
                    "type": "object",
                    "required": ["column", "fn"],
                    "properties": {
                        "column": {"type": "string", "title": "Column", "x-column": True},
                        "fn": {"type": "string", "title": "Function", "enum": AGG_FNS, "default": "sum"},
                        "alias": {"type": "string", "title": "Alias"},
                    },
                },
            },
        },
        "anyOf": [{"required": ["aggregations"]}],
    }

    def output_schema(self, input_schemas, config):
        src = input_schemas.get("in")
        by_name = {c["name"]: c for c in src or []}
        out = []
        for name in config.get("group_by") or []:
            out.append(col(name, (by_name.get(name) or {}).get("type", "unknown")))
        for agg in config.get("aggregations") or []:
            fn = agg.get("fn", "sum")
            alias = agg.get("alias") or f"{fn}_{agg.get('column')}"
            dtype = "bigint" if fn in ("count", "count_distinct") else ("double" if fn in _NUMERIC_RESULT else "unknown")
            out.append(col(alias, dtype))
        return {"out": out}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        from pyspark.sql import functions as F

        df = inputs["in"]
        group_by = config.get("group_by") or []
        aggs = config.get("aggregations") or []
        if not aggs:
            raise NodeExecutionError("transform.aggregate needs at least one aggregation")
        exprs = []
        used = set(df.columns)
        for spec in aggs:
            column = spec.get("column")
            fn = spec.get("fn", "sum")
            if column not in df.columns:
                raise NodeExecutionError(f"aggregate: column '{column}' not found")
            if fn not in AGG_FNS:
                raise NodeExecutionError(f"unsupported aggregate function '{fn}'")
            alias = spec.get("alias") or f"{fn}_{column}"
            base = alias
            i = 2
            while alias in used and alias not in group_by:
                alias = f"{base}_{i}"
                i += 1
            used.add(alias)
            if fn == "count_distinct":
                exprs.append(F.countDistinct(F.col(column)).alias(alias))
            else:
                exprs.append(getattr(F, fn)(F.col(column)).alias(alias))
        missing = [g for g in group_by if g not in df.columns]
        if missing:
            raise NodeExecutionError(f"aggregate: group_by columns not found: {missing}")
        grouped = df.groupBy(*group_by) if group_by else df
        return {"out": grouped.agg(*exprs)}
