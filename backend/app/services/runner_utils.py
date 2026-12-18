"""Topological ordering used by the backend (mirrors runner.topological_order)."""

from __future__ import annotations

from typing import Optional, Set


class SpecError(ValueError):
    pass


def topological_order(spec: dict, only: Optional[Set[str]] = None) -> list[str]:
    """Kahn's algorithm with deterministic ordering. Raises SpecError on cycles."""
    nodes = {n["id"]: n for n in spec.get("nodes", [])}
    ids = [n["id"] for n in spec.get("nodes", []) if only is None or n["id"] in only]
    id_set = set(ids)
    indeg: dict[str, int] = {i: 0 for i in ids}
    children: dict[str, list[str]] = {i: [] for i in ids}
    for edge in spec.get("edges", []):
        src, dst = edge.get("source"), edge.get("target")
        if src not in nodes or dst not in nodes:
            raise SpecError(f"edge references unknown node ({src!r} -> {dst!r})")
        if src in id_set and dst in id_set:
            children[src].append(dst)
            indeg[dst] += 1
    order: list[str] = []
    ready = [i for i in ids if indeg[i] == 0]
    while ready:
        ready.sort(key=lambda x: ids.index(x))
        cur = ready.pop(0)
        order.append(cur)
        for child in children[cur]:
            indeg[child] -= 1
            if indeg[child] == 0:
                ready.append(child)
    if len(order) != len(ids):
        raise SpecError(f"pipeline contains a cycle: {sorted(set(ids) - set(order))}")
    return order
