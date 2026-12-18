"""Node registry + auto-discovery."""

from __future__ import annotations

import importlib
import pkgutil
from typing import Dict, List, Type

from scooter_nodes.base import BaseNode

_REGISTRY: Dict[str, Type[BaseNode]] = {}
_DISCOVERED = False
_SUBGROUPS = ("sources", "transforms", "quality", "sinks")


def register(node_type: str):
    def decorator(cls: Type[BaseNode]) -> Type[BaseNode]:
        if not issubclass(cls, BaseNode):
            raise TypeError(f"{cls!r} is not a BaseNode subclass")
        if node_type in _REGISTRY and _REGISTRY[node_type] is not cls:
            raise ValueError(f"node type '{node_type}' is already registered")
        cls.type = node_type
        _REGISTRY[node_type] = cls
        return cls

    return decorator


def discover(force: bool = False) -> None:
    """Import every node module under sources/transforms/quality/sinks."""
    global _DISCOVERED
    if _DISCOVERED and not force:
        return
    import scooter_nodes

    for group in _SUBGROUPS:
        pkg_name = f"scooter_nodes.{group}"
        pkg = importlib.import_module(pkg_name)
        for mod in pkgutil.iter_modules(pkg.__path__):
            if mod.name.startswith("_"):
                continue
            importlib.import_module(f"{pkg_name}.{mod.name}")
    _DISCOVERED = True
    _ = scooter_nodes  # keep linter quiet


def get_node_class(node_type: str) -> Type[BaseNode]:
    discover()
    try:
        return _REGISTRY[node_type]
    except KeyError:
        raise KeyError(f"unknown node type '{node_type}'") from None


def get_node(node_type: str) -> BaseNode:
    return get_node_class(node_type)()


def all_nodes() -> List[BaseNode]:
    discover()
    return sorted((cls() for cls in _REGISTRY.values()), key=lambda n: n.type)


def catalog() -> List[dict]:
    return [node.catalog_entry() for node in all_nodes()]


def registered_types() -> List[str]:
    discover()
    return sorted(_REGISTRY)
