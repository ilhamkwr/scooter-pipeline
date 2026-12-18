"""source.rest_api — fetch JSON records from a REST API with basic pagination."""

from __future__ import annotations

import json
from typing import Any, Dict, List

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register


def _dig(payload: Any, path: str) -> Any:
    """Follow a dotted path (``data.items``) into a JSON structure."""
    if not path:
        return payload
    cur = payload
    for part in path.split("."):
        if isinstance(cur, dict) and part in cur:
            cur = cur[part]
        else:
            raise NodeExecutionError(f"records_path '{path}' not found at segment '{part}'")
    return cur


@register("source.rest_api")
class RestApiSourceNode(BaseNode):
    category = "source"
    title = "REST API"
    description = "Ambil data JSON dari REST API. Pagination dasar: page atau offset."
    inputs = []
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "required": ["url"],
        "properties": {
            "url": {"type": "string", "title": "URL"},
            "method": {"type": "string", "enum": ["GET", "POST"], "default": "GET", "title": "Method"},
            "headers": {"type": "object", "title": "Headers", "additionalProperties": {"type": "string"}},
            "params": {"type": "object", "title": "Query params", "additionalProperties": {"type": "string"}},
            "records_path": {"type": "string", "title": "Records path", "description": "Path ke array record, mis. data.items. Kosong = root."},
            "pagination": {
                "type": "object",
                "title": "Pagination",
                "properties": {
                    "mode": {"type": "string", "enum": ["none", "page", "offset"], "default": "none"},
                    "param": {"type": "string", "title": "Page/offset param", "default": "page"},
                    "size_param": {"type": "string", "title": "Size param", "default": "limit"},
                    "page_size": {"type": "integer", "default": 100},
                    "start": {"type": "integer", "default": 1},
                    "max_pages": {"type": "integer", "default": 5},
                },
            },
            "timeout_seconds": {"type": "number", "default": 30},
        },
    }

    def output_schema(self, input_schemas, config):
        return {"out": None}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        import pandas as pd
        import requests

        pag = config.get("pagination") or {}
        mode = pag.get("mode", "none")
        page_size = int(pag.get("page_size", 100))
        max_pages = int(pag.get("max_pages", 5))
        start = int(pag.get("start", 1))
        headers = {str(k): str(v) for k, v in (config.get("headers") or {}).items()}
        base_params = {str(k): str(v) for k, v in (config.get("params") or {}).items()}
        timeout = float(config.get("timeout_seconds", 30))

        records: List[Dict[str, Any]] = []
        current = start
        pages = 0
        while True:
            params = dict(base_params)
            if mode == "page":
                params[pag.get("param", "page")] = str(current)
                if pag.get("size_param"):
                    params[pag["size_param"]] = str(page_size)
            elif mode == "offset":
                params[pag.get("param", "offset")] = str(current)
                if pag.get("size_param"):
                    params[pag["size_param"]] = str(page_size)
            resp = requests.request(config.get("method", "GET"), config["url"], headers=headers, params=params, timeout=timeout)
            resp.raise_for_status()
            payload = resp.json()
            batch = _dig(payload, config.get("records_path", ""))
            if isinstance(batch, dict):
                batch = [batch]
            if not isinstance(batch, list):
                raise NodeExecutionError("records_path must point to a JSON array")
            records.extend(batch)
            pages += 1
            if mode == "none" or not batch or len(batch) < page_size or pages >= max_pages:
                break
            current += page_size if mode == "offset" else 1

        if not records:
            raise NodeExecutionError("REST API returned no records")
        # flatten nested values into JSON strings so Spark can build a schema
        flat = []
        for rec in records:
            if not isinstance(rec, dict):
                flat.append({"value": rec})
                continue
            flat.append({k: (json.dumps(v, ensure_ascii=False) if isinstance(v, (dict, list)) else v) for k, v in rec.items()})
        pdf = pd.DataFrame(flat)
        pdf = pdf.astype(object).where(pd.notna(pdf), None)
        ctx.metrics["pages"] = pages
        return {"out": spark.createDataFrame(pdf)}
