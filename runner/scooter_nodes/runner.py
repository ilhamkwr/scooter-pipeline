"""Execution engine: run one node as a Spark job, or preview a chain in memory."""

from __future__ import annotations

import datetime as dt
import time
import traceback
from decimal import Decimal
from typing import Any, Dict, List, Optional, Set, Tuple

from scooter_nodes.base import NodeExecutionError
from scooter_nodes.context import RunContext
from scooter_nodes.registry import get_node
from scooter_nodes.schema import from_spark


def utc_now() -> str:
    return dt.datetime.now(dt.timezone.utc).isoformat()


def _jsonable(value: Any) -> Any:
    if value is None or isinstance(value, (str, int, float, bool)):
        return value
    if isinstance(value, Decimal):
        return float(value)
    if isinstance(value, (dt.datetime, dt.date, dt.time)):
        return value.isoformat()
    if isinstance(value, (bytes, bytearray)):
        return value.decode("utf-8", errors="replace")
    if isinstance(value, dict):
        return {str(k): _jsonable(v) for k, v in value.items()}
    if isinstance(value, (list, tuple)):
        return [_jsonable(v) for v in value]
    return str(value)


def _nodes_by_id(spec: Dict[str, Any]) -> Dict[str, Dict[str, Any]]:
    return {n["id"]: n for n in spec.get("nodes", [])}


def _input_ports(spec: Dict[str, Any], node_id: str) -> List[Tuple[str, str, str]]:
    """Return (target_port, source_node_id, source_port) for a node."""
    out = []
    for e in spec.get("edges", []):
        if e.get("target") == node_id:
            out.append((e.get("target_port", "in"), e.get("source", ""), e.get("source_port", "out")))
    return out


def topological_order(spec: Dict[str, Any], only: Optional[Set[str]] = None) -> List[str]:
    """Kahn's algorithm with deterministic ordering. Raises on cycles/missing edges."""
    nodes = _nodes_by_id(spec)
    ids = [n["id"] for n in spec.get("nodes", []) if only is None or n["id"] in only]
    id_set = set(ids)
    indeg: Dict[str, int] = {i: 0 for i in ids}
    children: Dict[str, List[str]] = {i: [] for i in ids}
    for e in spec.get("edges", []):
        s, t = e.get("source"), e.get("target")
        if s not in nodes or t not in nodes:
            raise NodeExecutionError(f"edge {e.get('id')!r} references unknown node ({s!r} -> {t!r})")
        if s in id_set and t in id_set:
            children[s].append(t)
            indeg[t] += 1
    order: List[str] = []
    ready = [i for i in ids if indeg[i] == 0]
    while ready:
        cur = ready.pop(0)
        order.append(cur)
        for ch in children[cur]:
            indeg[ch] -= 1
            if indeg[ch] == 0:
                ready.append(ch)
                ready.sort(key=lambda x: ids.index(x))
    if len(order) != len(ids):
        remaining = sorted(set(ids) - set(order))
        raise NodeExecutionError(f"pipeline contains a cycle involving nodes: {remaining}")
    return order


def ancestors(spec: Dict[str, Any], target: str) -> Set[str]:
    parents: Dict[str, List[str]] = {}
    for e in spec.get("edges", []):
        parents.setdefault(e.get("target"), []).append(e.get("source"))
    seen: Set[str] = set()
    stack = [target]
    while stack:
        cur = stack.pop()
        if cur in seen:
            continue
        seen.add(cur)
        stack.extend(parents.get(cur, []))
    return seen


def execute_node(
    spec: Dict[str, Any],
    inputs: Dict[str, str],
    output_dir: str,
    ctx: RunContext,
    connections: Dict[str, Dict[str, Any]] | None = None,
    master: Optional[str] = None,
    with_packages: bool = True,
    spark=None,
) -> Dict[str, Any]:
    """Run a single node as a Spark job and write ``_meta.json`` + Parquet outputs.

    This is the function behind the Airflow task / node_runner.py CLI contract.
    """
    if connections:
        ctx.connections.update(connections)

    node_id = spec.get("id") or ctx.node_id or "node"
    node_type = spec.get("type")
    config = spec.get("config") or {}
    ctx.node_id = node_id
    ctx.output_dir = output_dir

    started_at = utc_now()
    t0 = time.time()
    meta: Dict[str, Any] = {
        "node_id": node_id,
        "node_type": node_type,
        "pipeline_id": ctx.pipeline_id,
        "run_id": ctx.run_id,
        "status": "running",
        "started_at": started_at,
        "finished_at": None,
        "duration_ms": None,
        "ports": {},
        "metrics": {},
        "error": None,
    }
    storage = ctx.storage()

    try:
        node = get_node(node_type)
        node.validate(config)

        if storage.root:
            wm = storage.read_watermark(ctx.pipeline_id, node_id)
            if wm is not None:
                ctx.watermarks[node_id] = wm
        ctx.metrics = {}

        if spark is None:
            from scooter_nodes.spark import build_spark

            spark = build_spark(
                app_name=f"scooter-{ctx.pipeline_id}-{node_id}",
                master=master,
                storage_root=ctx.storage_root,
                with_packages=with_packages,
            )

        input_dfs = {}
        for port, path in (inputs or {}).items():
            if not path:
                continue
            input_dfs[port] = spark.read.parquet(path)

        outputs = node.run(spark, input_dfs, config, ctx) or {}

        if not outputs and input_dfs:
            # Sinks return no dataset port; report the input row count/schema so
            # the UI can show what was written.
            first_input = next(iter(input_dfs.values()))
            meta["rows"] = sum(int(df.count()) for df in input_dfs.values())
            meta["input_schema"] = from_spark(first_input)

        ports_meta: Dict[str, Any] = {}
        for port, df in outputs.items():
            port_dir = f"{output_dir.rstrip('/')}/{port}"
            df.write.mode("overwrite").parquet(port_dir)
            rows = int(spark.read.parquet(port_dir).count())
            ports_meta[port] = {
                "path": port_dir,
                "rows": rows,
                "schema": from_spark(df),
            }
        meta["ports"] = ports_meta
        meta["metrics"] = _jsonable(ctx.metrics)

        if ctx.metrics.get("watermark") is not None and storage.root:
            storage.write_watermark(ctx.pipeline_id, node_id, ctx.metrics["watermark"], ctx.run_id)

        meta["status"] = "success"
        meta["finished_at"] = utc_now()
        meta["duration_ms"] = int((time.time() - t0) * 1000)
        storage.write_json(f"{output_dir.rstrip('/')}/_meta.json", meta)
        return meta
    except Exception as exc:  # noqa: BLE001
        meta["status"] = "failed"
        meta["error"] = f"{type(exc).__name__}: {exc}"
        meta["traceback"] = traceback.format_exc()
        meta["metrics"] = _jsonable(ctx.metrics)
        meta["finished_at"] = utc_now()
        meta["duration_ms"] = int((time.time() - t0) * 1000)
        try:
            storage.write_json(f"{output_dir.rstrip('/')}/_meta.json", meta)
        except Exception:  # pragma: no cover - best effort
            pass
        raise


def preview_pipeline(
    spec: Dict[str, Any],
    target_node_id: str,
    ctx: RunContext,
    limit: int = 100,
    master: Optional[str] = None,
    with_packages: bool = True,
    spark=None,
) -> Dict[str, Any]:
    """Execute the chain up to ``target_node_id`` in memory and return sample rows."""
    nodes = _nodes_by_id(spec)
    if target_node_id not in nodes:
        raise NodeExecutionError(f"unknown node id '{target_node_id}' in pipeline spec")

    wanted = ancestors(spec, target_node_id)
    order = topological_order(spec, only=wanted)

    if spark is None:
        from scooter_nodes.spark import build_spark

        spark = build_spark(
            app_name=f"scooter-preview-{ctx.pipeline_id}",
            master=master or "local[2]",
            storage_root=ctx.storage_root,
            with_packages=with_packages and master is None,
        )
        spark.sparkContext.setLogLevel("ERROR")

    frames: Dict[str, Dict[str, Any]] = {}
    for nid in order:
        node_spec = nodes[nid]
        node = get_node(node_spec["type"])
        config = node_spec.get("config") or {}
        node.validate(config)
        node_inputs: Dict[str, Any] = {}
        for target_port, src, src_port in _input_ports(spec, nid):
            src_frames = frames.get(src) or {}
            if src_port in src_frames:
                node_inputs[target_port] = src_frames[src_port]
            elif "out" in src_frames:
                node_inputs[target_port] = src_frames["out"]
        ctx.metrics = {}
        ctx.node_id = nid
        ctx.output_dir = ""
        outputs = node.run(spark, node_inputs, config, ctx) or {}
        if not outputs and node_inputs:
            outputs = {"out": next(iter(node_inputs.values()))}
        frames[nid] = outputs

    result = frames.get(target_node_id) or {}
    df = result.get("out") or (next(iter(result.values())) if result else None)
    if df is None:
        raise NodeExecutionError(f"node '{target_node_id}' produced no previewable dataset")
    schema = from_spark(df)
    rows = df.limit(int(limit)).collect()
    columns = [c["name"] for c in schema]
    data = [{c: _jsonable(row[c]) for c in columns} for row in rows]
    return {
        "node_id": target_node_id,
        "columns": columns,
        "schema": schema,
        "rows": data,
        "row_count": len(data),
        "limit": int(limit),
        "truncated": len(data) >= int(limit),
    }
