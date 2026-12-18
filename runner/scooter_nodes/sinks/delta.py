"""sink.delta — write / merge a Delta Lake table (requires delta-spark)."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.helpers import safe_expression
from scooter_nodes.registry import register


@register("sink.delta")
class DeltaSinkNode(BaseNode):
    category = "sink"
    title = "Delta Table"
    description = "Tulis ke Delta Lake: append, overwrite, atau merge by key. Butuh delta-spark."
    inputs = ["in"]
    outputs = []
    config_schema = {
        "type": "object",
        "required": ["path", "mode"],
        "properties": {
            "path": {"type": "string", "title": "Delta path", "description": "s3a://lake/delta/mart atau path lain."},
            "mode": {"type": "string", "enum": ["append", "overwrite", "merge"], "default": "append", "title": "Mode"},
            "merge_keys": {
                "type": "array",
                "title": "Merge keys",
                "description": "Untuk mode merge: kolom kunci yang dicocokkan.",
                "items": {"type": "string", "x-column": True},
            },
        },
    }

    def output_schema(self, input_schemas, config):
        return {}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        try:
            from delta.tables import DeltaTable
        except ImportError as exc:
            raise NodeExecutionError(
                "sink.delta requires the 'delta-spark' package and delta jars "
                "(pip install 'scooter-nodes[delta]', set SCOOTER_DELTA_ENABLED=1)."
            ) from exc

        df = inputs["in"]
        path = config["path"]
        mode = config.get("mode", "append")
        rows = int(df.count())
        if mode in ("append", "overwrite"):
            df.write.format("delta").mode(mode).save(path)
        elif mode == "merge":
            keys = config.get("merge_keys") or []
            if not keys:
                raise NodeExecutionError("sink.delta merge needs merge_keys")
            target = DeltaTable.forPath(spark, path)
            cond = " AND ".join(f"target.`{k}` = source.`{k}`" for k in keys)
            (
                target.alias("target")
                .merge(df.alias("source"), safe_expression(cond, "merge condition"))
                .whenMatchedUpdateAll()
                .whenNotMatchedInsertAll()
                .execute()
            )
        else:
            raise NodeExecutionError(f"sink.delta: unsupported mode '{mode}'")
        ctx.metrics["rows_written"] = rows
        ctx.metrics["target"] = path
        return {}
