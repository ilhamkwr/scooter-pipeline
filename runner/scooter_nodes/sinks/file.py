"""sink.file — export CSV or JSON as a downloadable artifact."""

from __future__ import annotations

import re
from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register


def _safe_name(name: str, fallback: str) -> str:
    return re.sub(r"[^A-Za-z0-9._-]", "_", (name or "").strip()) or fallback


@register("sink.file")
class FileSinkNode(BaseNode):
    category = "sink"
    title = "CSV / JSON File"
    description = "Export hasil ke CSV atau JSON (single file, bisa di-download)."
    inputs = ["in"]
    outputs = []
    config_schema = {
        "type": "object",
        "required": ["format"],
        "properties": {
            "format": {"type": "string", "enum": ["csv", "json"], "default": "csv", "title": "Format"},
            "file_name": {"type": "string", "title": "File name", "description": "mis. daily_revenue.csv"},
            "delimiter": {"type": "string", "title": "CSV delimiter", "default": ","},
            "include_header": {"type": "boolean", "title": "Include header (CSV)", "default": True},
        },
    }

    def output_schema(self, input_schemas, config):
        return {}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        df = inputs["in"]
        fmt = config.get("format", "csv")
        rows = int(df.count())
        dest = f"{ctx.output_dir}/artifact/data"
        single = df.coalesce(1)
        if fmt == "csv":
            (
                single.write.mode("overwrite")
                .option("header", "true" if config.get("include_header", True) else "false")
                .option("delimiter", config.get("delimiter", ","))
                .csv(dest)
            )
            default_name = f"{ctx.node_id}.csv"
            content_type = "text/csv"
        elif fmt == "json":
            single.write.mode("overwrite").json(dest)
            default_name = f"{ctx.node_id}.json"
            content_type = "application/json"
        else:
            raise NodeExecutionError(f"sink.file: unsupported format '{fmt}'")

        storage = ctx.storage()
        parts = [p for p in storage.list_dir(dest) if "part-" in p and not p.endswith(".crc")]
        if not parts:
            raise NodeExecutionError(f"sink.file: no output part file found under {dest}")
        part_path = storage.join(dest, sorted(parts)[0])
        file_name = _safe_name(config.get("file_name") or default_name, default_name)
        ctx.metrics["rows_written"] = rows
        ctx.metrics["artifacts"] = [
            {"filename": file_name, "path": part_path, "content_type": content_type, "rows": rows}
        ]
        return {}
