"""sink.jdbc — write to PostgreSQL (priority) with append / overwrite(truncate) / upsert."""

from __future__ import annotations

import re
from typing import Any, Dict, List

from scooter_nodes.base import BaseNode, NodeExecutionError
from scooter_nodes.helpers import check_table_name, jdbc_properties, jdbc_url, pg_type, quote_ident
from scooter_nodes.registry import register


def _staging_name(table: str, run_id: str) -> str:
    safe_run = re.sub(r"[^a-z0-9_]", "_", (run_id or "run").lower())[:24]
    return f"{table}_stg_{safe_run}"


@register("sink.jdbc")
class JdbcSinkNode(BaseNode):
    category = "sink"
    title = "Database (JDBC)"
    description = "Tulis ke PostgreSQL/MySQL. Mode: append, overwrite (truncate), upsert (PostgreSQL)."
    inputs = ["in"]
    outputs = []
    config_schema = {
        "type": "object",
        "required": ["connection_id", "table", "mode"],
        "properties": {
            "connection_id": {"type": "string", "title": "Connection"},
            "table": {"type": "string", "title": "Table", "description": "mis. mart.daily_revenue"},
            "mode": {
                "type": "string",
                "enum": ["append", "overwrite", "upsert"],
                "default": "append",
                "title": "Write mode",
                "description": "overwrite = truncate lalu insert (bukan drop table). upsert butuh key_columns (PostgreSQL).",
            },
            "key_columns": {
                "type": "array",
                "title": "Key columns (upsert)",
                "items": {"type": "string", "x-column": True},
            },
            "create_table_if_missing": {"type": "boolean", "default": True, "title": "Create table if missing"},
            "batchsize": {"type": "integer", "title": "JDBC batch size", "default": 1000, "minimum": 1},
        },
    }

    def output_schema(self, input_schemas, config):
        return {}

    # ── helpers ─────────────────────────────────────────────────────────
    def _pg_connect(self, conn: Dict[str, Any]):
        import psycopg

        return psycopg.connect(
            host=conn.get("host") or "localhost",
            port=int(conn.get("port") or 5432),
            dbname=conn.get("database") or "",
            user=conn.get("user") or "",
            password=conn.get("password") or "",
            autocommit=False,
        )

    def _create_table_ddl(self, df, table: str) -> str:
        cols = ", ".join(f"{quote_ident(f.name)} {pg_type(f.dataType.simpleString())}" for f in df.schema.fields)
        return f"CREATE TABLE IF NOT EXISTS {check_table_name(table)} ({cols})"

    # ── run ─────────────────────────────────────────────────────────────
    def run(self, spark, inputs, config, ctx) -> Dict[str, Any]:
        df = inputs["in"]
        conn = ctx.connection(config["connection_id"])
        url = jdbc_url(conn)
        props = jdbc_properties(conn)
        props["batchsize"] = str(config.get("batchsize", 1000))
        table = config["table"]
        mode = config.get("mode", "append")
        create_missing = bool(config.get("create_table_if_missing", True))
        driver = str(conn.get("driver") or "postgresql").lower()
        is_pg = driver in ("postgres", "postgresql")

        if mode == "upsert":
            if not is_pg:
                raise NodeExecutionError("sink.jdbc upsert is only supported for PostgreSQL")
            keys = config.get("key_columns") or []
            if not keys:
                raise NodeExecutionError("sink.jdbc upsert needs key_columns")
            missing = [k for k in keys if k not in df.columns]
            if missing:
                raise NodeExecutionError(f"sink.jdbc upsert: key columns not found: {missing}")
            return self._upsert(df, conn, url, props, table, keys, create_missing, ctx)

        if mode not in ("append", "overwrite"):
            raise NodeExecutionError(f"unsupported write mode '{mode}'")

        rows = int(df.count())
        if is_pg and create_missing:
            with self._pg_connect(conn) as pg:
                pg.execute(self._create_table_ddl(df, table))
                pg.commit()

        if mode == "overwrite":
            # truncate + insert for PostgreSQL (keeps the table & grants intact)
            if is_pg:
                with self._pg_connect(conn) as pg:
                    exists = pg.execute(
                        "SELECT to_regclass(%s) IS NOT NULL", (table,)
                    ).fetchone()[0]
                    if exists:
                        pg.execute(f"TRUNCATE TABLE {check_table_name(table)}")
                    pg.commit()
                df.write.mode("append").jdbc(url=url, table=table, properties=props)
            else:
                df.write.mode("overwrite").option("truncate", "true").jdbc(url=url, table=table, properties=props)
        else:
            df.write.mode("append").jdbc(url=url, table=table, properties=props)

        ctx.metrics["rows_written"] = rows
        ctx.metrics["target"] = f"{conn.get('database')}.{table}"
        ctx.metrics["mode"] = mode
        return {}

    def _upsert(self, df, conn, url, props, table: str, keys: List[str], create_missing: bool, ctx) -> Dict[str, Any]:
        staging = _staging_name(table, ctx.run_id)
        df.write.mode("overwrite").jdbc(url=url, table=staging, properties=props)
        target = check_table_name(table)
        staging_q = check_table_name(staging)
        columns = [f.name for f in df.schema.fields]
        col_list = ", ".join(quote_ident(c) for c in columns)
        key_list = ", ".join(quote_ident(k) for k in keys)
        updates = [c for c in columns if c not in keys]
        try:
            with self._pg_connect(conn) as pg:
                if create_missing:
                    pg.execute(f"CREATE TABLE IF NOT EXISTS {target} (LIKE {staging_q} INCLUDING ALL)")
                if updates:
                    set_clause = ", ".join(f"{quote_ident(c)} = EXCLUDED.{quote_ident(c)}" for c in updates)
                    conflict = f"ON CONFLICT ({key_list}) DO UPDATE SET {set_clause}"
                else:
                    conflict = f"ON CONFLICT ({key_list}) DO NOTHING"
                sql = f"INSERT INTO {target} ({col_list}) SELECT {col_list} FROM {staging_q} {conflict}"
                cur = pg.execute(sql)
                affected = cur.rowcount
                count_row = pg.execute(f"SELECT count(*) FROM {staging_q}").fetchone()
                staged = int(count_row[0]) if count_row else 0
                pg.commit()
            with self._pg_connect(conn) as pg:
                pg.execute(f"DROP TABLE IF EXISTS {staging_q}")
                pg.commit()
        except Exception as exc:  # noqa: BLE001
            raise NodeExecutionError(f"sink.jdbc upsert failed: {exc}") from exc

        ctx.metrics["rows_written"] = staged
        ctx.metrics["rows_affected"] = int(affected) if affected and affected > 0 else staged
        ctx.metrics["target"] = f"{conn.get('database')}.{table}"
        ctx.metrics["mode"] = "upsert"
        ctx.metrics["staging_table"] = staging
        return {}
