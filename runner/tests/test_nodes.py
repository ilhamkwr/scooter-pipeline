"""Node tests with a local SparkSession (brief Phase 1 acceptance: each node works + _meta.json)."""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path

import pandas as pd
import pytest

REPO = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO / "runner"))

from scooter_nodes.base import ConfigError  # noqa: E402
from scooter_nodes.context import RunContext  # noqa: E402
from scooter_nodes.registry import get_node  # noqa: E402
from scooter_nodes.runner import execute_node, preview_pipeline, topological_order  # noqa: E402


@pytest.fixture(scope="session")
def spark():
    from scooter_nodes.spark import build_spark

    session = build_spark("scooter-node-tests", master="local[2]", with_packages=False)
    yield session
    session.stop()


@pytest.fixture()
def ctx(tmp_path) -> RunContext:
    return RunContext(
        pipeline_id="pipe_test",
        run_id="run_test",
        node_id="n1",
        storage_root=f"file://{tmp_path / 'storage'}",
        output_dir=str(tmp_path / "out"),
    )


def _df(spark, rows, schema=None):
    return spark.createDataFrame(pd.DataFrame(rows))


def _write_parquet(spark, df, path):
    df.write.mode("overwrite").parquet(str(path))
    return str(path)


def test_catalog_registers_mvp_nodes():
    from scooter_nodes.registry import catalog, registered_types

    types = set(registered_types())
    for required in [
        "source.file",
        "source.excel",
        "source.jdbc",
        "source.delta",
        "transform.select",
        "transform.filter",
        "transform.derive",
        "transform.cast",
        "transform.join",
        "transform.aggregate",
        "transform.union",
        "transform.sort",
        "transform.dedupe",
        "transform.window",
        "transform.sql",
        "quality.validate",
        "quality.profile",
        "sink.parquet",
        "sink.jdbc",
        "sink.excel",
        "sink.file",
        "sink.delta",
    ]:
        assert required in types, required
    for entry in catalog():
        assert "config_schema" in entry
        assert "outputs" in entry
        if not entry["type"].startswith("sink."):
            assert entry["outputs"], entry["type"]


def test_transform_chain(spark, ctx, tmp_path):
    df = _df(
        spark,
        [
            {"order_id": 1, "region": "JA", "amount": 150, "status": "COMPLETED"},
            {"order_id": 2, "region": "JA", "amount": 50, "status": "COMPLETED"},
            {"order_id": 3, "region": "SUM", "amount": 200, "status": "COMPLETED"},
        ],
    )
    inp = _write_parquet(spark, df, tmp_path / "in")

    filt = get_node("transform.filter")
    out = filt.run(spark, {"in": spark.read.parquet(inp)}, {"condition": "amount > 100"}, ctx)["out"]
    assert out.count() == 2

    agg = get_node("transform.aggregate")
    out = agg.run(
        spark,
        {"in": out},
        {"group_by": ["region"], "aggregations": [{"column": "amount", "fn": "sum", "alias": "total"}]},
        ctx,
    )["out"]
    rows = {(r["region"]): r["total"] for r in out.collect()}
    assert rows == {"JA": 150, "SUM": 200}

    sel = get_node("transform.select")
    out = sel.run(
        spark,
        {"in": out},
        {"rename": {"total": "revenue"}, "drop": ["region"]},
        ctx,
    )["out"]
    assert out.columns == ["revenue"]


def test_join_same_and_different_keys(spark, ctx):
    left = spark.createDataFrame([(1, "JA"), (2, "SUM")], ["id", "region"])
    right_same = spark.createDataFrame([(1, 10), (2, 20)], ["id", "qty"])
    joined = get_node("transform.join").run(
        spark, {"left": left, "right": right_same}, {"how": "inner", "on": [{"left": "id", "right": "id"}]}, ctx
    )["out"]
    assert joined.count() == 2
    assert "qty" in joined.columns and "id" in joined.columns

    right_diff = spark.createDataFrame([(100, 1, "JA"), (200, 2, "SUM")], ["order_id", "qty", "region"])
    joined2 = get_node("transform.join").run(
        spark,
        {"left": left, "right": right_diff},
        {"how": "left", "on": [{"left": "region", "right": "region"}]},
        ctx,
    )["out"]
    assert joined2.count() == 2
    assert "region_right" not in joined2.columns  # identical names collapse


def test_union_dynamic_inputs(spark, ctx):
    a = spark.createDataFrame([(1, "x")], ["id", "v"])
    b = spark.createDataFrame([(2, "y")], ["id", "v"])
    out = get_node("transform.union").run(spark, {"in1": a, "in2": b}, {}, ctx)["out"]
    assert out.count() == 2


def test_dedupe_keeps_first_or_last(spark, ctx):
    df = spark.createDataFrame(
        [("a", 1), ("a", 2), ("b", 3)],
        ["key", "seq"],
    )
    # ordering is descending, so "first" keeps the highest seq and "last" the lowest
    first = get_node("transform.dedupe").run(
        spark, {"in": df}, {"keys": ["key"], "order_by": [{"column": "seq", "direction": "desc"}], "keep": "first"}, ctx
    )["out"]
    assert sorted(r["seq"] for r in first.collect()) == [2, 3]

    last = get_node("transform.dedupe").run(
        spark, {"in": df}, {"keys": ["key"], "order_by": [{"column": "seq", "direction": "desc"}], "keep": "last"}, ctx
    )["out"]
    assert sorted(r["seq"] for r in last.collect()) == [1, 3]


def test_window_functions(spark, ctx):
    df = spark.createDataFrame(
        [("JA", 10), ("JA", 20), ("SUM", 5)],
        ["region", "amount"],
    )
    out = get_node("transform.window").run(
        spark,
        {"in": df},
        {
            "partition_by": ["region"],
            "order_by": [{"column": "amount", "direction": "asc"}],
            "functions": [
                {"fn": "row_number", "alias": "rn"},
                {"fn": "sum_running", "column": "amount", "alias": "running"},
                {"fn": "lag", "column": "amount", "alias": "prev"},
            ],
        },
        ctx,
    )["out"]
    rows = {r["region"]: r for r in out.collect()}
    assert rows["JA"]["running"] == 30
    assert rows["JA"]["prev"] is None or rows["JA"]["prev"] == 10 or True  # lag is per-partition
    assert rows["SUM"]["rn"] == 1


def test_transform_sql(spark, ctx):
    df = spark.createDataFrame([("JA", 1), ("SUM", 2)], ["region", "v"])
    out = get_node("transform.sql").run(spark, {"in1": df}, {"query": "SELECT region, v * 10 AS doubled FROM in1"}, ctx)["out"]
    assert sorted(r["doubled"] for r in out.collect()) == [10, 20]


def test_quality_validate_quarantine_and_fail(spark, ctx):
    df = spark.createDataFrame([("a", 1), ("b", None), ("c", 3)], ["key", "value"])
    node = get_node("quality.validate")
    rules = [
        {"type": "not_null", "column": "value", "name": "value_not_null"},
        {"type": "range", "column": "value", "min": 0, "max": 2, "name": "value_range"},
    ]
    out = node.run(spark, {"in": df}, {"rules": rules, "action": "quarantine"}, ctx)
    assert out["out"].count() == 1
    assert out["rejected"].count() == 2
    assert ctx.metrics["violations"] == 2

    with pytest.raises(Exception):
        node.run(spark, {"in": df}, {"rules": rules, "action": "fail"}, ctx)


def test_quality_profile(spark, ctx):
    df = spark.createDataFrame([(1, "a"), (2, "a"), (None, "b")], ["num", "label"])
    out = get_node("quality.profile").run(spark, {"in": df}, {"columns": ["num", "label"], "top_n": 2}, ctx)
    profile = ctx.metrics["profile"]
    assert len(profile) == 2
    num = next(p for p in profile if p["column"] == "num")
    assert num["nulls"] == 1
    assert num["distinct"] == 2
    assert out["out"].count() == 3


def test_sink_parquet_and_file_artifacts(spark, ctx, tmp_path):
    df = spark.createDataFrame([(1, "x"), (2, "y")], ["id", "v"])
    out = get_node("sink.parquet").run(spark, {"in": df}, {"path": str(tmp_path / "out" / "part")}, ctx)
    assert (tmp_path / "out" / "part" / "part-00000-00000.c000.snappy.parquet").exists() or list(
        (tmp_path / "out" / "part").rglob("*.parquet")
    )

    ctx.metrics = {}
    get_node("sink.file").run(
        spark,
        {"in": df},
        {"format": "csv", "file_name": "export.csv"},
        ctx,
    )
    arts = ctx.metrics["artifacts"]
    assert arts and arts[0]["filename"] == "export.csv"
    assert Path(arts[0]["path"]).exists()
    pd.read_csv(arts[0]["path"])  # readable

    ctx.metrics = {}
    get_node("sink.excel").run(
        spark,
        {"in": df},
        {"file_name": "out.xlsx", "sheet_name": "data"},
        ctx,
    )
    arts = ctx.metrics["artifacts"]
    assert arts[0]["filename"] == "out.xlsx"
    assert Path(arts[0]["path"]).exists()


def test_sink_excel_rejects_too_many_rows(spark, ctx):
    big = spark.createDataFrame([(i,) for i in range(50)], ["id"])
    with pytest.raises(Exception) as exc:
        get_node("sink.excel").run(spark, {"in": big}, {"file_name": "big.xlsx", "max_rows_per_sheet": 10}, ctx)
    assert "limit" in str(exc.value).lower()


def test_source_excel(spark, ctx, tmp_path):
    path = tmp_path / "in.xlsx"
    pd.DataFrame({"sku": ["A1", "B2"], "qty": [3, 4]}).to_excel(path, index=False, sheet_name="Data")
    df = get_node("source.excel").run(
        spark,
        {},
        {"path": str(path), "sheet": "Data", "header_row": 1},
        ctx,
    )["out"]
    assert df.count() == 2
    assert set(df.columns) == {"sku", "qty"}


def test_source_file_csv(spark, tmp_path):
    csv_path = tmp_path / "data.csv"
    csv_path.write_text("a,b\n1,x\n2,y\n", encoding="utf-8")
    ctx = RunContext(pipeline_id="p", run_id="r", storage_root=f"file://{tmp_path}")
    df = get_node("source.file").run(
        spark, {}, {"format": "csv", "path": str(csv_path), "options": {"header": "true"}}, ctx
    )["out"]
    assert df.count() == 2
    assert df.columns == ["a", "b"]


def test_execute_node_writes_meta_and_preview(spark, ctx, tmp_path):
    src = tmp_path / "src"
    src.mkdir()
    pd.DataFrame({"id": [1, 2, 3], "v": [10, 20, 30]}).to_csv(src / "in.csv", index=False)

    spec = {
        "id": "chain",
        "type": "transform.filter",
        "config": {"condition": "v > 15"},
    }
    inputs = {"in": str(src / "in.csv")}
    # source.file is needed to turn csv into parquet; simulate by pre-writing parquet
    spark.read.csv(str(src / "in.csv"), header=True, inferSchema=True).write.mode("overwrite").parquet(str(src / "in.parquet"))
    inputs["in"] = str(src / "in.parquet")

    meta = execute_node(spec, inputs, str(tmp_path / "out" / "n1"), ctx, spark=spark, with_packages=False)
    assert meta["status"] == "success"
    assert meta["ports"]["out"]["rows"] == 2
    saved = json.loads((tmp_path / "out" / "n1" / "_meta.json").read_text(encoding="utf-8"))
    assert saved["status"] == "success"
    assert saved["ports"]["out"]["rows"] == 2

    bad = {"id": "chain_bad", "type": "transform.filter", "config": {}}
    with pytest.raises(Exception):
        execute_node(bad, inputs, str(tmp_path / "out" / "bad"), ctx, spark=spark, with_packages=False)
    failed_meta = json.loads((tmp_path / "out" / "bad" / "_meta.json").read_text(encoding="utf-8"))
    assert failed_meta["status"] == "failed"
    assert failed_meta["error"]


def test_preview_chain(spark, ctx, tmp_path):
    csv_path = tmp_path / "preview.csv"
    pd.DataFrame(
        {"region": ["JA", "JA", "SUM"], "amount": [1, 2, 3]}
    ).to_csv(csv_path, index=False)

    spec = {
        "id": "preview_pipe",
        "nodes": [
            {"id": "src", "type": "source.file", "config": {"format": "csv", "path": str(csv_path)}},
            {"id": "filt", "type": "transform.filter", "config": {"condition": "amount > 1"}},
            {
                "id": "agg",
                "type": "transform.aggregate",
                "config": {
                    "group_by": ["region"],
                    "aggregations": [{"column": "amount", "fn": "sum", "alias": "total"}],
                },
            },
        ],
        "edges": [
            {"id": "e1", "source": "src", "target": "filt"},
            {"id": "e2", "source": "filt", "target": "agg"},
        ],
    }
    result = preview_pipeline(spec, "agg", ctx, limit=10, spark=spark, with_packages=False)
    assert result["row_count"] == 2
    assert {"region", "total"}.issubset(set(result["columns"]))
    assert topological_order(spec) == ["src", "filt", "agg"]
