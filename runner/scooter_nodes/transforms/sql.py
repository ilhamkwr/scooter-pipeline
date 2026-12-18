"""transform.sql — run a user Spark SQL query with inputs exposed as views in1..inN."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.helpers import safe_expression
from scooter_nodes.registry import register


@register("transform.sql")
class SqlNode(BaseNode):
    category = "transform"
    title = "SQL"
    description = "Query Spark SQL bebas. Input tersedia sebagai view in1, in2, ..."
    inputs = ["in1"]
    outputs = ["out"]
    dynamic_inputs = True
    config_schema = {
        "type": "object",
        "required": ["query"],
        "properties": {
            "query": {
                "type": "string",
                "title": "Spark SQL query",
                "default": "SELECT * FROM in1",
                "description": "Contoh: SELECT region, sum(amount) AS revenue FROM in1 GROUP BY region",
            }
        },
    }

    def output_schema(self, input_schemas, config):
        return {"out": None}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        query = safe_expression(config.get("query"), "query")
        for port, df in inputs.items():
            df.createOrReplaceTempView(port)
        try:
            return {"out": spark.sql(query)}
        except Exception as exc:  # noqa: BLE001
            raise NodeExecutionError(f"transform.sql failed: {exc}") from exc
