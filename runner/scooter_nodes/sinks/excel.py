"""sink.excel — export the result to an .xlsx artifact (downloadable from the UI)."""

from __future__ import annotations

import io
import re
from typing import Any, Dict, List

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.registry import register

EXCEL_MAX_ROWS = 1_048_576
EXCEL_MAX_DATA_ROWS = EXCEL_MAX_ROWS - 1  # header row


def _safe_name(name: str, fallback: str) -> str:
    name = re.sub(r"[^A-Za-z0-9._-]", "_", (name or "").strip()) or fallback
    if not name.lower().endswith(".xlsx"):
        name += ".xlsx"
    return name


@register("sink.excel")
class ExcelSinkNode(BaseNode):
    category = "sink"
    title = "Excel (.xlsx)"
    description = "Export hasil ke file Excel yang bisa di-download dari Run Monitor."
    inputs = ["in"]
    outputs = []
    config_schema = {
        "type": "object",
        "properties": {
            "file_name": {"type": "string", "title": "File name", "default": "export.xlsx"},
            "sheet_name": {"type": "string", "title": "Sheet name", "default": "data"},
            "include_header": {"type": "boolean", "title": "Include header", "default": True},
            "on_overflow": {
                "type": "string",
                "enum": ["fail", "split"],
                "default": "fail",
                "title": "If more than Excel limit",
                "description": "fail = gagal dengan pesan jelas; split = pecah ke beberapa sheet.",
            },
            "max_rows_per_sheet": {"type": "integer", "title": "Max rows per sheet", "default": EXCEL_MAX_DATA_ROWS, "minimum": 1, "maximum": EXCEL_MAX_DATA_ROWS},
        },
    }

    def output_schema(self, input_schemas, config):
        return {}

    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        import pandas as pd

        df = inputs["in"]
        rows = int(df.count())
        limit = int(config.get("max_rows_per_sheet", EXCEL_MAX_DATA_ROWS))
        if rows > limit and config.get("on_overflow", "fail") == "fail":
            raise NodeExecutionError(
                f"sink.excel: {rows:,} rows exceeds Excel's limit ({limit:,} data rows per sheet). "
                "Use sink.jdbc or sink.parquet for large data, or set on_overflow='split'."
            )
        pdf = df.toPandas()
        col_order = list(pdf.columns)
        file_name = _safe_name(config.get("file_name") or f"{ctx.node_id}.xlsx", "export.xlsx")
        base_sheet = str(config.get("sheet_name") or "data")
        include_header = bool(config.get("include_header", True))

        buf = io.BytesIO()
        sheets: List[str] = []
        with pd.ExcelWriter(buf, engine="openpyxl") as writer:
            if rows > limit and config.get("on_overflow") == "split":
                part = 0
                for start in range(0, max(len(pdf), 1), limit):
                    chunk = pdf.iloc[start : start + limit]
                    sheet = f"{base_sheet}_{part + 1}"[:31]
                    chunk.to_excel(writer, sheet_name=sheet, index=False, header=include_header)
                    sheets.append(sheet)
                    part += 1
            else:
                sheet = base_sheet[:31]
                pdf[col_order].to_excel(writer, sheet_name=sheet, index=False, header=include_header)
                sheets.append(sheet)

        path = f"{ctx.output_dir}/artifact/{file_name}"
        ctx.storage().write_bytes(path, buf.getvalue())
        ctx.metrics["rows_written"] = rows
        ctx.metrics["sheets"] = sheets
        ctx.metrics["artifacts"] = [
            {
                "filename": file_name,
                "path": path,
                "content_type": "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
                "rows": rows,
            }
        ]
        return {}
