#!/usr/bin/env python3
"""Scooter Pipeline node runner.

Contract (Section 4.3 of the brief):

    node_runner.py --node-spec '<json>' --inputs '<json>' --output 's3a://.../runs/p/run/n2/' \
                   --run-context '{"run_id": "...", "logical_date": "...", "pipeline_id": "..."}'

Extra subcommands:
    node_runner.py preview --pipeline-spec-file spec.json --node-id n3 --limit 100 --result-file out.json
    node_runner.py catalog

Every node runs as its own Spark job. The runner writes output Parquet per port
and a ``_meta.json`` next to it; on failure ``_meta.json`` records status=failed
and the process exits non-zero.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
from typing import Any, Dict, Optional

HERE = os.path.dirname(os.path.abspath(__file__))
if HERE not in sys.path:
    sys.path.insert(0, HERE)


def _load_json_arg(value: Optional[str], what: str) -> Dict[str, Any]:
    if value is None or value == "":
        return {}
    if value.startswith("@"):
        with open(value[1:], encoding="utf-8") as fh:
            return json.load(fh)
    try:
        return json.loads(value)
    except json.JSONDecodeError as exc:
        raise SystemExit(f"invalid JSON for {what}: {exc}")


def _write_result(path: Optional[str], payload: Dict[str, Any]) -> None:
    if path:
        os.makedirs(os.path.dirname(os.path.abspath(path)), exist_ok=True)
        with open(path, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, indent=2, default=str)
    else:
        print(json.dumps(payload, default=str))


def cmd_execute(args: argparse.Namespace) -> int:
    from scooter_nodes.context import RunContext
    from scooter_nodes.runner import execute_node

    spec = _load_json_arg(args.node_spec, "--node-spec")
    inputs = _load_json_arg(args.inputs, "--inputs")
    run_ctx = _load_json_arg(args.run_context, "--run-context")
    ctx = RunContext.from_dict(
        run_ctx,
        node_id=spec.get("id") or run_ctx.get("node_id") or "",
        pipeline_id=run_ctx.get("pipeline_id") or "pipeline",
        run_id=run_ctx.get("run_id") or "run",
    )
    if args.connections_file:
        with open(args.connections_file, encoding="utf-8") as fh:
            ctx.connections.update(json.load(fh))
    try:
        meta = execute_node(
            spec,
            inputs,
            args.output,
            ctx,
            master=args.spark_master,
            with_packages=not args.no_packages,
        )
    except Exception as exc:  # noqa: BLE001
        print(f"[node_runner] FAILED {spec.get('id')}: {exc}", file=sys.stderr)
        return 1
    print(f"[node_runner] {meta['node_id']} {meta['status']} in {meta['duration_ms']}ms")
    return 0


def cmd_preview(args: argparse.Namespace) -> int:
    from scooter_nodes.context import RunContext
    from scooter_nodes.runner import preview_pipeline

    if args.pipeline_spec_file:
        with open(args.pipeline_spec_file, encoding="utf-8") as fh:
            spec = json.load(fh)
    else:
        spec = _load_json_arg(args.pipeline_spec, "--pipeline-spec")
    run_ctx = _load_json_arg(args.run_context, "--run-context")
    ctx = RunContext.from_dict(run_ctx, pipeline_id=run_ctx.get("pipeline_id") or spec.get("id") or "pipeline")
    if args.connections_file:
        with open(args.connections_file, encoding="utf-8") as fh:
            ctx.connections.update(json.load(fh))
    try:
        result = preview_pipeline(
            spec,
            args.node_id,
            ctx,
            limit=args.limit,
            master=args.spark_master,
            with_packages=not args.no_packages,
        )
    except Exception as exc:  # noqa: BLE001
        _write_result(args.result_file, {"error": f"{type(exc).__name__}: {exc}"})
        print(f"[node_runner] preview failed: {exc}", file=sys.stderr)
        return 1
    _write_result(args.result_file, result)
    return 0


def cmd_catalog(_args: argparse.Namespace) -> int:
    from scooter_nodes.registry import catalog

    json.dump(catalog(), sys.stdout, indent=2)
    print()
    return 0


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="node_runner", description="Scooter Pipeline Spark node runner")
    sub = parser.add_subparsers(dest="command")

    run = sub.add_parser("run", help="execute one node (default)")
    run.add_argument("--node-spec", required=True)
    run.add_argument("--inputs", default="{}")
    run.add_argument("--output", required=True)
    run.add_argument("--run-context", default="{}")
    run.add_argument("--connections-file", default=None, help="JSON file with resolved connection configs")
    run.add_argument("--spark-master", default=None)
    run.add_argument("--no-packages", action="store_true", help="do not resolve maven packages (jars already provided)")
    run.set_defaults(func=cmd_execute)

    prev = sub.add_parser("preview", help="run a chain up to a node and print sample rows")
    prev.add_argument("--pipeline-spec-file", default=None)
    prev.add_argument("--pipeline-spec", default=None)
    prev.add_argument("--node-id", required=True)
    prev.add_argument("--limit", type=int, default=100)
    prev.add_argument("--run-context", default="{}")
    prev.add_argument("--connections-file", default=None)
    prev.add_argument("--result-file", default=None)
    prev.add_argument("--spark-master", default=None)
    prev.add_argument("--no-packages", action="store_true")
    prev.set_defaults(func=cmd_preview)

    cat = sub.add_parser("catalog", help="print the node catalog JSON")
    cat.set_defaults(func=cmd_catalog)

    return parser


def main(argv: Optional[list] = None) -> int:
    argv = list(sys.argv[1:] if argv is None else argv)
    # Backwards/contract compatible: no subcommand => "run" (Airflow passes flags directly)
    if not argv or argv[0].startswith("-"):
        argv = ["run", *argv]
    parser = build_parser()
    args = parser.parse_args(argv)
    if not hasattr(args, "func"):
        parser.print_help()
        return 2
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
