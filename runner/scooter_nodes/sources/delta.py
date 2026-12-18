"""source.delta — read a Delta Lake table (requires delta-spark)."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register


@register("source.delta")
class DeltaSourceNode(BaseNode):
    category = "source"
    title = "Delta Table"
    description = "Baca Delta Lake table. Butuh package delta-spark di runtime."
    inputs = []
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "required": ["path"],
        "properties": {
            "path": {"type": "string", "title": "Delta path", "description": "file://..., s3a://bucket/path, ds path."},
            "version": {"type": "integer", "title": "Version as of", "description": "Opsional: baca versi tertentu."},
        },
    }

    def output_schema(self, input_schemas, config):
        return {"out": None}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        try:
            import delta  # noqa: F401
        except ImportError as exc:
            raise NodeExecutionError(
                "source.delta requires the 'delta-spark' package and delta jars "
                "(pip install 'scooter-nodes[delta]', then set SCOOTER_DELTA_ENABLED=1 so Spark enables "
                "io.delta.sql.DeltaSparkSessionExtension)."
            ) from exc
        reader = spark.read.format("delta")
        if config.get("version") is not None:
            reader = reader.option("versionAsOf", str(int(config["version"])))
        return {"out": reader.load(config["path"])}
