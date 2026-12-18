"""Pipeline spec validation: structure, edges/ports, config schema, schema propagation."""

from __future__ import annotations

import re
from dataclasses import dataclass, field
from typing import Any, Iterable

from jsonschema import Draft202012Validator

from app.services import schema_propagation


@dataclass
class Issue:
    node_id: str | None
    code: str
    message: str
    severity: str = "error"

    def to_dict(self) -> dict:
        return {"node_id": self.node_id, "code": self.code, "message": self.message, "severity": self.severity}


@dataclass
class ValidationResult:
    valid: bool
    errors: list[Issue] = field(default_factory=list)
    warnings: list[Issue] = field(default_factory=list)
    node_schemas: dict[str, list | None] = field(default_factory=dict)

    def to_dict(self) -> dict:
        return {
            "valid": self.valid,
            "errors": [e.to_dict() for e in self.errors],
            "warnings": [w.to_dict() for w in self.warnings],
            "node_schemas": self.node_schemas,
        }


def _port(edge: dict, kind: str, default: str) -> str:
    value = edge.get(f"{kind}_port")
    return default if value in (None, "") else str(value)


def _topological_order(nodes: list[dict], edges: list[dict]) -> tuple[list[str], list[str]]:
    """Return (order, cycle_nodes). Deterministic."""
    ids = [n["id"] for n in nodes]
    children: dict[str, list[str]] = {i: [] for i in ids}
    indeg: dict[str, int] = {i: 0 for i in ids}
    for e in edges:
        s, t = e.get("source"), e.get("target")
        if s in children and t in children:
            children[s].append(t)
            indeg[t] += 1
    order: list[str] = []
    ready = [i for i in ids if indeg[i] == 0]
    while ready:
        cur = ready.pop(0)
        order.append(cur)
        for ch in children[cur]:
            indeg[ch] -= 1
            if indeg[ch] == 0:
                ready.append(ch)
    return order, sorted(set(ids) - set(order))


def _check_ports(
    node: dict, edges: list[dict], index: dict[str, dict], nodes: list[dict], errors: list[Issue]
) -> None:
    entry = index.get(node["type"])
    if entry is None:
        return
    incoming = [e for e in edges if e.get("target") == node["id"]]
    dynamic = entry.get("dynamic_inputs")
    required_inputs = [p for p in entry.get("inputs", []) if not dynamic]
    ports = {_port(e, "target", "in") for e in incoming}
    for port in required_inputs:
        if port not in ports:
            errors.append(Issue(node["id"], "missing_port", f"node needs an incoming edge into port '{port}'"))
    if not dynamic and len(incoming) > 1:
        errors.append(
            Issue(node["id"], "multiple_inputs", f"node '{node['type']}' accepts one input port; got {len(incoming)}")
        )
    if dynamic and len(incoming) > 4:
        errors.append(Issue(node["id"], "too_many_inputs", "too many inputs (max 4)"))
    for e in incoming:
        src_node = next((n for n in nodes if n["id"] == e.get("source")), None)
        if src_node is None:
            continue
        src_entry = index.get(src_node["type"])
        if src_entry is None:
            continue
        if _port(e, "source", "out") not in src_entry.get("outputs", []):
            errors.append(
                Issue(
                    node["id"],
                    "bad_source_port",
                    f"source '{e['source']}' has no output port '{_port(e, 'source', 'out')}' "
                    f"(available: {', '.join(src_entry.get('outputs', []))})",
                )
            )


def _single_source(spec: dict, node_id: str) -> str | None:
    for edge in spec.get("edges", []):
        if edge.get("target") == node_id:
            return edge.get("source")
    return None


def _check_known_columns(
    node: dict,
    config: dict,
    node_schemas: dict[str, list | None],
    spec: dict,
    errors: list[Issue],
) -> None:
    """Column-level checks when the input schema is known."""
    ntype = node["type"]
    source_id = _single_source(spec, node["id"])
    known = {c["name"] for c in (node_schemas.get(source_id) or [])}
    if not known:
        return

    def missing(column: str | None) -> bool:
        return bool(column) and column not in known

    if ntype == "transform.select":
        for col in config.get("columns") or []:
            if missing(col):
                errors.append(Issue(node["id"], "unknown_column", f"select column '{col}' does not exist in input"))
        for col in config.get("drop") or []:
            if missing(col):
                errors.append(Issue(node["id"], "unknown_column", f"drop column '{col}' does not exist in input"))
        for old in (config.get("rename") or {}):
            if missing(old):
                errors.append(Issue(node["id"], "unknown_column", f"rename source '{old}' does not exist in input"))
    elif ntype == "transform.cast":
        for cast in config.get("casts") or []:
            if missing(cast.get("column")):
                errors.append(Issue(node["id"], "unknown_column", f"cast column '{cast.get('column')}' does not exist in input"))
    elif ntype == "transform.aggregate":
        for agg in config.get("aggregations") or []:
            if missing(agg.get("column")):
                errors.append(Issue(node["id"], "unknown_column", f"aggregate column '{agg.get('column')}' does not exist in input"))
        for col in config.get("group_by") or []:
            if missing(col):
                errors.append(Issue(node["id"], "unknown_column", f"group_by column '{col}' does not exist in input"))
    elif ntype == "transform.sort":
        for spec_col in config.get("order_by") or []:
            if missing(spec_col.get("column")):
                errors.append(Issue(node["id"], "unknown_column", f"sort column '{spec_col.get('column')}' does not exist in input"))
    elif ntype == "transform.dedupe":
        for col in config.get("keys") or []:
            if missing(col):
                errors.append(Issue(node["id"], "unknown_column", f"dedupe key '{col}' does not exist in input"))
        for spec_col in config.get("order_by") or []:
            if missing(spec_col.get("column")):
                errors.append(Issue(node["id"], "unknown_column", f"dedupe order column '{spec_col.get('column')}' does not exist in input"))
    elif ntype == "quality.profile":
        for col in config.get("columns") or []:
            if missing(col):
                errors.append(Issue(node["id"], "unknown_column", f"profile column '{col}' does not exist in input"))
    elif ntype == "quality.validate":
        for rule in config.get("rules") or []:
            if rule.get("type") == "expression":
                if not rule.get("condition"):
                    errors.append(Issue(node["id"], "invalid_rule", "expression rule needs a condition"))
            elif missing(rule.get("column")):
                errors.append(Issue(node["id"], "unknown_column", f"validate rule column '{rule.get('column')}' does not exist in input"))


def validate_pipeline(
    spec: dict,
    catalog_index: dict[str, dict] | None = None,
    connection_ids: Iterable[str] = (),
    file_ids: Iterable[str] = (),
) -> ValidationResult:
    from app.services.catalog import catalog_index as _index

    index = catalog_index or _index()
    connection_ids = set(connection_ids)
    file_ids = set(file_ids)

    errors: list[Issue] = []
    warnings: list[Issue] = []
    node_schemas: dict[str, list | None] = {}

    if not isinstance(spec, dict):
        return ValidationResult(False, [Issue(None, "invalid_spec", "spec must be a JSON object")])

    pipeline_id = spec.get("id")
    if not pipeline_id or not isinstance(pipeline_id, str) or not re.fullmatch(r"[A-Za-z0-9_-]{1,120}", pipeline_id):
        errors.append(Issue(None, "bad_pipeline_id", "pipeline id must be 1-120 chars of [A-Za-z0-9_-]"))

    nodes = [n for n in (spec.get("nodes") or []) if isinstance(n, dict)]
    edges = [e for e in (spec.get("edges") or []) if isinstance(e, dict)]
    if not nodes:
        errors.append(Issue(None, "no_nodes", "pipeline has no nodes"))

    ids = [n.get("id") for n in nodes]
    if any(not i for i in ids):
        errors.append(Issue(None, "bad_node_id", "every node needs a non-empty id"))
    seen: set[str] = set()
    for nid in ids:
        if nid in seen:
            errors.append(Issue(nid, "duplicate_node_id", f"duplicate node id '{nid}'"))
        seen.add(nid)

    nodes_by_id = {n.get("id"): n for n in nodes}

    for edge in edges:
        if edge.get("source") not in nodes_by_id or edge.get("target") not in nodes_by_id:
            errors.append(
                Issue(None, "bad_edge", f"edge {edge.get('id')} references unknown node ({edge.get('source')} -> {edge.get('target')})")
            )

    for node in nodes:
        nid = node.get("id")
        ntype = node.get("type")
        entry = index.get(ntype)
        if entry is None:
            errors.append(Issue(nid, "unknown_node_type", f"unknown node type '{ntype}'"))
            continue
        config = node.get("config") or {}
        schema = entry.get("config_schema") or {}
        validator = Draft202012Validator(schema)
        for err in sorted(validator.iter_errors(config), key=lambda e: list(e.absolute_path)):
            path = ".".join(str(p) for p in err.absolute_path) or "(root)"
            errors.append(Issue(nid, "config_invalid", f"{path}: {err.message}"))
        if schema.get("properties"):
            allowed = set(schema["properties"].keys())
            for key in config:
                if key not in allowed and schema.get("additionalProperties") is not False:
                    warnings.append(Issue(nid, "config_unknown_key", f"unknown config key '{key}'", severity="warning"))
        if ntype == "sink.jdbc" and config.get("mode") == "upsert" and not config.get("key_columns"):
            errors.append(Issue(nid, "upsert_needs_keys", "sink.jdbc upsert requires key_columns"))
        if ntype in ("source.excel", "source.file") and not config.get("file_id") and not config.get("path"):
            errors.append(Issue(nid, "missing_source_path", "source needs 'file_id' (upload) or 'path'"))
        if ntype in ("source.file", "source.excel") and config.get("file_id") and config["file_id"] not in file_ids:
            errors.append(Issue(nid, "unknown_file", f"file_id '{config['file_id']}' not found in Files"))
        if "connection_id" in config and config["connection_id"] not in connection_ids:
            errors.append(Issue(nid, "unknown_connection", f"connection '{config['connection_id']}' not found in Connections"))

    for node in nodes:
        if node.get("type") in index:
            _check_ports(node, edges, index, nodes, errors)

    order, cycles = _topological_order(nodes, edges)
    for nid in cycles:
        errors.append(Issue(nid, "cycle", f"pipeline contains a cycle involving '{nid}'"))

    if not cycles:
        try:
            node_schemas = schema_propagation.propagate(spec, index)
        except Exception as exc:  # noqa: BLE001
            errors.append(Issue(None, "schema_propagation_failed", str(exc)))
        for node in nodes:
            if node.get("type") in index:
                _check_known_columns(node, node.get("config") or {}, node_schemas, spec, errors)

    schedule = spec.get("schedule")
    if schedule:
        try:
            from croniter import croniter

            croniter(schedule, __import__("datetime").datetime(2020, 1, 1))
        except Exception:  # noqa: BLE001
            warnings.append(Issue(None, "bad_schedule", f"schedule '{schedule}' is not a valid cron expression", severity="warning"))

    return ValidationResult(valid=not errors, errors=errors, warnings=warnings, node_schemas=node_schemas)
