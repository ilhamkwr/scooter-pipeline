"""Lightweight, JSON-serialisable column schema helpers."""

from __future__ import annotations

from typing import Any, Dict, List, Optional

ColumnSchema = Dict[str, Any]
Schema = List[ColumnSchema]


def col(name: str, dtype: str = "unknown", nullable: bool = True) -> ColumnSchema:
    return {"name": name, "type": dtype, "nullable": nullable}


def from_spark(obj: Any) -> Schema:
    """Convert a Spark DataFrame or StructType into our schema list."""
    struct = getattr(obj, "schema", obj)
    return [
        {"name": f.name, "type": f.dataType.simpleString(), "nullable": bool(f.nullable)}
        for f in struct.fields
    ]


def names(schema: Optional[Schema]) -> List[str]:
    if not schema:
        return []
    return [c["name"] for c in schema]


def find(schema: Optional[Schema], name: str) -> Optional[ColumnSchema]:
    for c in schema or []:
        if c["name"] == name:
            return c
    return None


def numeric(type_name: str) -> bool:
    t = (type_name or "").lower()
    return any(k in t for k in ("int", "long", "short", "byte", "double", "float", "decimal"))
