"""Contract tests for the node_runner CLI (the process the backend spawns)."""
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO = Path(__file__).resolve().parents[1]
RUNNER = REPO / "node_runner.py"
PY = sys.executable


def _run(node_spec, inputs, output, run_context, expect_ok=True):
    cmd = [
        PY, str(RUNNER), "run",
        "--node-spec", json.dumps(node_spec),
        "--inputs", json.dumps(inputs),
        "--output", str(output),
        "--run-context", json.dumps(run_context),
        "--spark-master", "local[2]",
        "--no-packages",
    ]
    env = dict(os.environ)
    proc = subprocess.run(cmd, capture_output=True, text=True, env=env, timeout=600)
    meta_path = output / "_meta.json"
    meta = json.loads(meta_path.read_text()) if meta_path.exists() else {}
    if expect_ok:
        assert proc.returncode == 0, proc.stderr[-2000:]
        assert meta.get("status") == "success", meta
        assert meta.get("ports") or meta.get("rows"), meta
    else:
        assert proc.returncode != 0
        assert meta.get("status") == "failed", meta
    return meta, proc


def test_cli_execute_source_filter_sink(tmp_path):
    src = tmp_path / "in.csv"
    src.write_text("id,amount\n1,150\n2,50\n3,300\n", encoding="utf-8")

    meta, proc = _run(
        {"id": "src", "type": "source.file", "config": {"format": "csv", "path": str(src), "options": {"header": "true"}}},
        {},
        tmp_path / "out_src",
        {"pipeline_id": "p", "run_id": "r"},
    )
    src_out = meta["ports"]["out"]["path"]
    assert meta["ports"]["out"]["rows"] == 3

    meta2, _ = _run(
        {"id": "filt", "type": "transform.filter", "config": {"condition": "amount > 100"}},
        {"in": src_out},
        tmp_path / "out_filt",
        {"pipeline_id": "p", "run_id": "r"},
    )
    assert meta2["ports"]["out"]["rows"] == 2

    sink_out = tmp_path / "out_sink"
    meta3, _ = _run(
        {"id": "sink", "type": "sink.parquet", "config": {}},
        {"in": meta2["ports"]["out"]["path"]},
        sink_out,
        {"pipeline_id": "p", "run_id": "r"},
    )
    assert meta3.get("rows") == 2
    assert list(sink_out.rglob("*.parquet"))


def test_cli_failure_records_meta_and_nonzero_exit(tmp_path):
    meta, proc = _run(
        {"id": "bad", "type": "transform.filter", "config": {"condition": "missing_col > 1"}},
        {"in": str(tmp_path / "nope.parquet")},
        tmp_path / "out_bad",
        {"pipeline_id": "p", "run_id": "r"},
        expect_ok=False,
    )
    assert meta.get("status") == "failed"
    assert meta.get("error")
    assert proc.returncode != 0


def test_cli_preview_writes_preview_json(tmp_path):
    src = tmp_path / "in.csv"
    src.write_text("a,b\n1,x\n2,y\n3,z\n", encoding="utf-8")
    cmd = [
        PY, str(RUNNER), "preview",
        "--pipeline-spec", json.dumps({
            "nodes": [
                {"id": "src", "type": "source.file", "config": {"format": "csv", "path": str(src), "options": {"header": "true"}}},
                {"id": "filt", "type": "transform.filter", "config": {"condition": "a > 1"}},
            ],
            "edges": [{"id": "e1", "source": "src", "target": "filt"}],
        }),
        "--node-id", "filt",
        "--result-file", str(tmp_path / "preview.json"),
        "--run-context", json.dumps({"pipeline_id": "p", "run_id": "r"}),
        "--spark-master", "local[2]",
        "--no-packages",
    ]
    proc = subprocess.run(cmd, capture_output=True, text=True, timeout=600)
    assert proc.returncode == 0, proc.stderr[-2000:]
    preview = json.loads((tmp_path / "preview.json").read_text())
    assert preview["row_count"] == 2
