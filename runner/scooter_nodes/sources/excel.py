"""source.excel — read .xlsx/.xls via pandas + openpyxl, then create a Spark DataFrame."""

from __future__ import annotations

import io
import re
from typing import Any, Dict, List, Optional

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register

_RANGE_RE = re.compile(r"^([A-Za-z]+)(\d+):([A-Za-z]+)(\d+)$")


@register("source.excel")
class ExcelSourceNode(BaseNode):
    category = "source"
    title = "Excel (.xlsx)"
    description = "Baca sheet Excel hasil upload. Untuk file besar gunakan Parquet/PostgreSQL."
    inputs = []
    outputs = ["out"]
    config_schema = {
        "type": "object",
        "properties": {
            "file_id": {"type": "string", "title": "Uploaded Excel file", "description": "ID file dari menu Files."},
            "path": {"type": "string", "title": "Storage path", "description": "Alternatif file_id (file:// atau s3a://)."},
            "sheet": {"type": "string", "title": "Sheet", "description": "Nama sheet atau nomor urut (0-based). Default: sheet pertama.", "default": "0"},
            "header_row": {"type": "integer", "title": "Header row (1-based)", "default": 1, "minimum": 1},
            "cell_range": {"type": "string", "title": "Cell range", "description": "Opsional, mis. A2:D500 (baris pertama range dianggap header)."},
            "treat_as_string": {
                "type": "array",
                "items": {"type": "string"},
                "title": "Kolom sebagai teks",
                "description": "Kolom yang dipaksa string (mis. ID dengan leading zero).",
            },
            "max_size_mb": {"type": "number", "title": "Max file size (MB)", "default": 100, "minimum": 1},
        },
    }

    def output_schema(self, input_schemas, config):
        return {"out": None}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        import pandas as pd

        storage = ctx.storage()
        if config.get("file_id"):
            path = storage.resolve_upload(config["file_id"], ctx.workspace_id)
        elif config.get("path"):
            path = config["path"]
        else:
            raise NodeExecutionError("source.excel needs 'file_id' or 'path'")

        max_mb = float(config.get("max_size_mb", 100))
        try:
            size = storage.file_size(path)
        except Exception as exc:  # noqa: BLE001
            raise NodeExecutionError(f"cannot access file {path}: {exc}") from exc
        if size > max_mb * 1024 * 1024:
            raise NodeExecutionError(
                f"file is {size / 1048576:.1f} MB, above max_size_mb={max_mb}. "
                "Convert to Parquet or load into PostgreSQL and use source.jdbc."
            )

        data = storage.read_bytes(path)

        sheet_cfg: Any = config.get("sheet", "0")
        if sheet_cfg is None or sheet_cfg == "":
            sheet_cfg = 0
        if isinstance(sheet_cfg, str) and sheet_cfg.strip().lstrip("-").isdigit():
            sheet_cfg = int(sheet_cfg.strip())

        header = max(int(config.get("header_row", 1)) - 1, 0)
        usecols: Optional[str] = None
        nrows: Optional[int] = None
        if config.get("cell_range"):
            m = _RANGE_RE.match(config["cell_range"].strip())
            if not m:
                raise NodeExecutionError(f"invalid cell_range {config['cell_range']!r}; expected e.g. A2:D500")
            c1, r1, c2, r2 = m.group(1).upper(), int(m.group(2)), m.group(3).upper(), int(m.group(4))
            if r2 < r1 or c2 < c1:
                raise NodeExecutionError(f"invalid cell_range {config['cell_range']!r}")
            usecols = f"{c1}:{c2}"
            header = r1 - 1
            nrows = r2 - r1

        dtype = {}
        treat_as_string = config.get("treat_as_string") or []
        try:
            pdf = pd.read_excel(
                io.BytesIO(data),
                sheet_name=sheet_cfg,
                header=header,
                usecols=usecols,
                nrows=nrows,
                dtype={c: str for c in treat_as_string} if treat_as_string else None,
                engine="openpyxl",
            )
        except ValueError as exc:
            raise NodeExecutionError(f"failed to read Excel sheet {sheet_cfg!r}: {exc}") from exc

        if isinstance(pdf, dict):  # pragma: no cover - defensive
            pdf = next(iter(pdf.values()))

        # normalise headers
        new_cols: List[str] = []
        counts: Dict[str, int] = {}
        for idx, c in enumerate(pdf.columns):
            name = str(c).strip() if str(c).strip() and not str(c).startswith("Unnamed:") else f"column_{idx + 1}"
            if name in counts:
                counts[name] += 1
                name = f"{name}_{counts[name]}"
            else:
                counts[name] = 1
            new_cols.append(name)
        pdf.columns = new_cols

        # pandas NaN -> None, Timestamp -> datetime, numpy scalars -> python
        pdf = pdf.astype(object).where(pd.notna(pdf), None)
        try:
            df = spark.createDataFrame(pdf)
        except Exception as exc:  # noqa: BLE001
            raise NodeExecutionError(f"cannot convert Excel sheet to Spark DataFrame: {exc}") from exc
        ctx.metrics["sheet"] = str(sheet_cfg)
        ctx.metrics["source_rows"] = int(len(pdf))
        return {"out": df}
