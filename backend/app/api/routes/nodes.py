"""Node catalog endpoints."""

from __future__ import annotations

from fastapi import APIRouter, HTTPException

from app.services.catalog import catalog, node_config_schema

router = APIRouter(prefix="/api/nodes", tags=["nodes"])


@router.get("/catalog")
def node_catalog():
    return {"nodes": catalog()}


@router.get("/{node_type}")
def node_type(node_type: str):
    schema = node_config_schema(node_type)
    if schema is None:
        raise HTTPException(status_code=404, detail=f"unknown node type '{node_type}'")
    return {"type": node_type, "config_schema": schema}
