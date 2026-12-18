"""Scooter Pipeline node catalog.

This package is imported by BOTH the Spark node runner (execution) and the
FastAPI backend (catalog, config validation, schema propagation). Therefore no
module at import time may import pyspark/pandas — those are imported lazily
inside ``run()`` implementations.
"""

__version__ = "0.1.0"

from scooter_nodes.base import (  # noqa: F401
    BaseNode,
    ConfigError,
    NodeError,
    NodeExecutionError,
    validate_config,
)
from scooter_nodes.registry import catalog, get_node, get_node_class, register  # noqa: F401
