"""source.file — CSV / JSON / Parquet / text from object storage or local disk."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register
from scooter_nodes.schema import col

FORMAT_SCHEMA = {
    "type": "object",
    "required": ["format"],
    "properties": {
        "file_id": {
            "type": "string",
            "title": "Uploaded file",
            "description": "ID file hasil upload di menu Files (uploads/<workspace>/<file_id>/...).",
        },
        "path": {
            "type": "string",
            "title": "Storage path",
            "description": "Alternatif file_id: path langsung (file://, s3a://, atau relatif terhadap STORAGE_ROOT).",
        },
        "format": {"type": "string", "enum": ["csv", "json", "parquet", "text"], "default": "csv", "title": "Format"},
        "options": {
            "type": "object",
            "title": "Reader options",
            "description": "Opsi reader Spark: delimiter, sep, header, inferSchema, multiline, quote, escape, ...",
            "additionalProperties": {"type": "string"},
        },
        "incremental": {
            "type": "object",
            "title": "Incremental",
            "properties": {
                "column": {"type": "string", "title": "Watermark column"},
                "initial_value": {"type": "string", "title": "Initial watermark"},
            },
        },
    },
}


@register("source.file")
class FileSourceNode(BaseNode):
    category = "source"
    title = "File / Object Storage"
    description = "Baca CSV, JSON, Parquet, atau text dari upload/MinIO/S3."
    inputs = []
    outputs = ["out"]
    config_schema = FORMAT_SCHEMA

    def output_schema(self, input_schemas, config):
        return {"out": None}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        storage = ctx.storage()
        fmt = config.get("format", "csv")
        if config.get("file_id"):
            path = storage.resolve_upload(config["file_id"], ctx.workspace_id)
        elif config.get("path"):
            path = config["path"]
            if "://" not in path and not path.startswith("/"):
                path = storage.join(ctx.storage_root or str(storage.root), path)
        else:
            raise NodeExecutionError("source.file needs either 'file_id' or 'path'")

        opts = {str(k): str(v) for k, v in (config.get("options") or {}).items()}
        if fmt == "csv":
            reader = spark.read
            reader = reader.option("header", opts.pop("header", "true"))
            reader = reader.option("inferSchema", opts.pop("inferSchema", "true"))
            for k, v in opts.items():
                reader = reader.option(k, v)
            df = reader.csv(path)
        elif fmt == "json":
            reader = spark.read
            reader = reader.option("multiLine", opts.pop("multiline", "false"))
            for k, v in opts.items():
                reader = reader.option(k, v)
            df = reader.json(path)
        elif fmt == "parquet":
            df = spark.read.parquet(path)
        elif fmt == "text":
            df = spark.read.text(path)
        else:
            raise NodeExecutionError(f"unsupported format '{fmt}'")

        inc = config.get("incremental") or {}
        wm_col = inc.get("column")
        if wm_col:
            value = ctx.watermarks.get(ctx.node_id, inc.get("initial_value"))
            if value not in (None, ""):
                from pyspark.sql import functions as F

                df = df.filter(F.col(wm_col) > F.lit(value))
            new_value = df.agg({wm_col: "max"}).collect()[0][0]
            if new_value is not None:
                ctx.metrics["watermark"] = str(new_value)
        return {"out": df}
