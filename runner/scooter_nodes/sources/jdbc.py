"""source.jdbc — read a table or SQL query from PostgreSQL (priority) or other RDBMS."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.helpers import jdbc_properties, jdbc_url, safe_expression
from scooter_nodes.registry import register


@register("source.jdbc")
class JdbcSourceNode(BaseNode):
    category = "source"
    title = "Database (JDBC)"
    description = "Baca tabel/query dari PostgreSQL (prioritas), MySQL, SQL Server, Oracle. Mendukung incremental watermark."
    inputs = []
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "required": ["connection_id"],
        "properties": {
            "connection_id": {"type": "string", "title": "Connection", "description": "ID koneksi (menu Connections)."},
            "table": {"type": "string", "title": "Table", "description": "mis. public.orders"},
            "query": {"type": "string", "title": "Custom SQL query", "description": "Alternatif table. Dibungkus sebagai subquery."},
            "incremental": {
                "type": "object",
                "title": "Incremental",
                "properties": {
                    "column": {"type": "string", "title": "Watermark column"},
                    "initial_value": {"type": "string", "title": "Initial watermark"},
                },
            },
            "num_partitions": {"type": "integer", "title": "Partitions", "minimum": 1},
            "partition_column": {"type": "string", "title": "Partition column"},
            "lower_bound": {"type": "string", "title": "Lower bound"},
            "upper_bound": {"type": "string", "title": "Upper bound"},
        },
    }

    def output_schema(self, input_schemas, config):
        return {"out": None}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        conn = ctx.connection(config["connection_id"])
        url = jdbc_url(conn)
        props = jdbc_properties(conn)
        table = config.get("table")
        query = config.get("query")
        if query:
            dbtable = f"({safe_expression(query, 'query')}) AS scooter_src"
        elif table:
            dbtable = table
        else:
            raise NodeExecutionError("source.jdbc needs 'table' or 'query'")

        n = config.get("num_partitions")
        pcol = config.get("partition_column")
        if n and pcol and config.get("lower_bound") is not None and config.get("upper_bound") is not None:
            df = spark.read.jdbc(
                url=url,
                table=dbtable,
                column=pcol,
                lowerBound=str(config["lower_bound"]),
                upperBound=str(config["upper_bound"]),
                numPartitions=int(n),
                properties=props,
            )
        else:
            df = spark.read.jdbc(url=url, table=dbtable, properties=props)

        inc = config.get("incremental") or {}
        wm_col = inc.get("column")
        if wm_col:
            from pyspark.sql import functions as F

            value = ctx.watermarks.get(ctx.node_id, inc.get("initial_value"))
            if value not in (None, ""):
                df = df.filter(F.col(wm_col) > F.lit(value))
            new_value = df.agg({wm_col: "max"}).collect()[0][0]
            if new_value is not None:
                ctx.metrics["watermark"] = str(new_value)
        return {"out": df}
