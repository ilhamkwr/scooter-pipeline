"""transform.select — keep / rename / drop columns."""

from __future__ import annotations

from typing import Any, Dict

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register


@register("transform.select")
class SelectNode(BaseNode):
    category = "transform"
    title = "Select / Rename / Drop"
    description = "Pilih kolom, rename, dan drop kolom."
    inputs = ["in"]
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "properties": {
            "columns": {
                "type": "array",
                "items": {"type": "string", "x-column": True},
                "title": "Keep columns",
                "description": "Kosongkan untuk mempertahankan semua kolom.",
            },
            "rename": {
                "type": "object",
                "title": "Rename",
                "description": "Map kolom lama ke nama baru.",
                "additionalProperties": {"type": "string"},
            },
            "drop": {
                "type": "array",
                "items": {"type": "string", "x-column": True},
                "title": "Drop columns",
            },
        },
    }

    def output_schema(self, input_schemas, config):
        src = input_schemas.get("in")
        if src is None:
            return {"out": None}
        cols = [dict(c) for c in src]
        keep = config.get("columns") or []
        if keep:
            by_name = {c["name"]: c for c in cols}
            cols = [dict(by_name[k]) for k in keep if k in by_name]
        rename = config.get("rename") or {}
        for c in cols:
            if c["name"] in rename:
                c["name"] = rename[c["name"]]
        drop = set(config.get("drop") or [])
        return {"out": [c for c in cols if c["name"] not in drop]}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        df = inputs["in"]
        keep = config.get("columns") or []
        if keep:
            missing = [c for c in keep if c not in df.columns]
            if missing:
                raise NodeExecutionError(f"columns not found: {missing}")
            df = df.select(*keep)
        for old, new in (config.get("rename") or {}).items():
            if old not in df.columns:
                raise NodeExecutionError(f"rename: column '{old}' not found")
            df = df.withColumnRenamed(old, new)
        drop = [c for c in (config.get("drop") or []) if c in df.columns]
        if drop:
            df = df.drop(*drop)
        return {"out": df}
