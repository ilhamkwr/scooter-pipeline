"""Small shared helpers for node implementations (no heavy imports)."""

from __future__ import annotations

import re
from typing import Any, Dict

from scooter_nodes.base import NodeExecutionError

_IDENT_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_TABLE_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*(\.[A-Za-z_][A-Za-z0-9_]*)?$")

_PG_TYPES = {
    "string": "text",
    "integer": "integer",
    "int": "integer",
    "long": "bigint",
    "bigint": "bigint",
    "short": "smallint",
    "smallint": "smallint",
    "byte": "smallint",
    "double": "double precision",
    "float": "double precision",
    "decimal": "numeric",
    "boolean": "boolean",
    "date": "date",
    "timestamp": "timestamp",
    "binary": "bytea",
}


def safe_expression(expr: str, what: str = "expression") -> str:
    """Reject obviously unsafe SQL snippets before handing them to Spark's parser.

    This is *not* a substitute for Spark's own parser — it only blocks statement
    separators/comments and empty strings so user text can never smuggle a second
    statement. User expressions are always parsed by Spark SQL, never eval'ed.
    """
    if expr is None or not str(expr).strip():
        raise NodeExecutionError(f"{what} must not be empty")
    text = str(expr)
    for bad in (";", "--", "/*", "*/"):
        if bad in text:
            raise NodeExecutionError(f"{what} may not contain '{bad}': {text[:120]!r}")
    return text


def quote_ident(name: str) -> str:
    """Quote an SQL identifier for PostgreSQL after validating it is a plain identifier."""
    if "\"" in name:
        return "\"" + name.replace("\"", "\"\"") + "\""
    if not _IDENT_RE.match(name):
        raise NodeExecutionError(f"invalid identifier: {name!r}")
    return "\"" + name + "\""


def check_table_name(table: str) -> str:
    """Allow ``table`` or ``schema.table``; qualified names get quoted per part."""
    if not table or not _TABLE_RE.match(table):
        raise NodeExecutionError(f"invalid table name: {table!r} (expected name or schema.name)")
    return ".".join(quote_ident(part) for part in table.split("."))


def pg_type(spark_type: str) -> str:
    t = (spark_type or "").lower()
    for key in ("decimal", "timestamp_ntz", "timestamp", "date", "boolean", "binary"):
        if t.startswith(key):
            return _PG_TYPES.get(key, "text")
    for key in ("bigint", "long", "int", "short", "byte", "double", "float", "string"):
        if t.startswith(key):
            return _PG_TYPES.get(key, "text")
    return "text"


def jdbc_url(conn: Dict[str, Any]) -> str:
    driver = str(conn.get("driver") or "postgresql").lower()
    host = conn.get("host") or "localhost"
    port = conn.get("port") or (5432 if driver.startswith("postgres") else 3306)
    database = conn.get("database") or ""
    if driver in ("postgres", "postgresql"):
        return f"jdbc:postgresql://{host}:{port}/{database}"
    if driver == "mysql":
        return f"jdbc:mysql://{host}:{port}/{database}"
    if driver in ("mssql", "sqlserver"):
        return f"jdbc:sqlserver://{host}:{port};databaseName={database}"
    if driver == "oracle":
        return f"jdbc:oracle:thin:@{host}:{port}/{database}"
    raise NodeExecutionError(f"unsupported jdbc driver '{driver}'")


_JDBC_DRIVERS = {
    "postgresql": "org.postgresql.Driver",
    "postgres": "org.postgresql.Driver",
    "mysql": "com.mysql.cj.jdbc.Driver",
    "mssql": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    "sqlserver": "com.microsoft.sqlserver.jdbc.SQLServerDriver",
    "oracle": "oracle.jdbc.OracleDriver",
}


def jdbc_properties(conn: Dict[str, Any]) -> Dict[str, str]:
    driver = str(conn.get("driver") or "postgresql").lower()
    props = {
        "user": str(conn.get("user") or ""),
        "password": str(conn.get("password") or ""),
        "driver": _JDBC_DRIVERS.get(driver, "org.postgresql.Driver"),
    }
    return props
