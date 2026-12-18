"""sink.parquet — write Parquet (optionally partitioned) to storage."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register


@register("sink.parquet")
class ParquetSinkNode(BaseNode):
    category = "sink"
    title = "Parquet"
    description = "Tulis hasil ke Parquet (mode overwrite/append, opsional partitionBy)."
    inputs = ["in"]
    outputs = []
    config_schema = {
        "type": "object",
        "properties": {
            "path": {"type": "string", "title": "Path (kosong = output run node)", "description": "Contoh: s3a://lake/marts/daily_revenue"},
            "mode": {"type": "string", "enum": ["overwrite", "append"], "default": "overwrite", "title": "Write mode"},
            "partition_by": {"type": "array", "title": "Partition by", "items": {"type": "string", "x-column": True}},
            "compression": {"type": "string", "enum": ["snappy", "gzip", "none"], "default": "snappy", "title": "Compression"},
        },
    }

    def output_schema(self, input_schemas, config):
        return {}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        df = inputs["in"]
        dest = config.get("path") or f"{ctx.output_dir}/out/data"
        writer = df.write.mode(config.get("mode", "overwrite")).option("compression", config.get("compression", "snappy"))
        parts = config.get("partition_by") or []
        missing = [p for p in parts if p not in df.columns]
        if missing:
            raise NodeExecutionError(f"sink.parquet: partition columns not found: {missing}")
        if parts:
            writer = writer.partitionBy(*parts)
        writer.parquet(dest)
        rows = int(df.count())
        ctx.metrics["rows_written"] = rows
        ctx.metrics["target"] = dest
        return {}
