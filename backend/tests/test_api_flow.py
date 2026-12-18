"""End-to-end: upload -> create/validate/publish -> run (local Spark) -> verify output."""

from __future__ import annotations

import io
import json

import pandas as pd
import pytest

CSV = """order_id,region,amount,status
1,JA,150,COMPLETED
2,JA,50,COMPLETED
3,SUM,200,COMPLETED
4,JA,300,CANCELLED
"""


def _spec(nodes, edges, schedule=None, pipeline_id="orders_daily"):
    return {
        "id": pipeline_id,
        "name": "Orders Daily",
        "description": "filter+aggregate orders",
        "schedule": schedule,
        "timezone": "Asia/Jakarta",
        "default_args": {"retries": 1, "retry_delay_seconds": 30},
        "nodes": nodes,
        "edges": edges,
    }


def _node(nid, ntype, config, position=(0, 0)):
    return {"id": nid, "type": ntype, "label": nid, "config": config, "position": {"x": position[0], "y": position[1]}}


def _upload(client, headers, filename: str, content: bytes, content_type: str) -> str:
    resp = client.post(
        "/api/files",
        headers=headers,
        files={"file": (filename, content, content_type)},
    )
    assert resp.status_code == 201, resp.text
    return resp.json()["id"]


def _pipeline_spec(file_id: str) -> dict:
    return _spec(
        nodes=[
            _node("src", "source.file", {"format": "csv", "file_id": file_id}),
            _node("filt", "transform.filter", {"condition": "amount > 100"}, (200, 0)),
            _node(
                "agg",
                "transform.aggregate",
                {
                    "group_by": ["region"],
                    "aggregations": [{"column": "amount", "fn": "sum", "alias": "total"}],
                },
                (400, 0),
            ),
            _node("sink", "sink.parquet", {"mode": "overwrite"}, (600, 0)),
        ],
        edges=[
            {"id": "e1", "source": "src", "target": "filt"},
            {"id": "e2", "source": "filt", "target": "agg"},
            {"id": "e3", "source": "agg", "target": "sink"},
        ],
    )


def test_health_and_auth(client):
    health = client.get("/api/health")
    assert health.status_code == 200
    assert health.json()["status"] == "ok"
    assert health.json()["runner_present"] is True

    assert client.get("/api/pipelines").status_code == 401
    bad = client.post("/api/auth/login", json={"email": "admin@example.com", "password": "wrong"})
    assert bad.status_code == 401
    good = client.post("/api/auth/login", json={"email": "admin@example.com", "password": "admin12345"})
    assert good.status_code == 200
    assert good.json()["user"]["role"] == "admin"


def test_catalog_has_mvp_nodes(client, admin):
    resp = client.get("/api/nodes/catalog", headers=admin)
    assert resp.status_code == 200
    nodes = {n["type"]: n for n in resp.json()["nodes"]}
    for required in [
        "source.file",
        "source.excel",
        "source.jdbc",
        "transform.select",
        "transform.filter",
        "transform.aggregate",
        "transform.join",
        "quality.validate",
        "sink.parquet",
        "sink.jdbc",
        "sink.excel",
    ]:
        assert required in nodes, required
    assert nodes["transform.filter"]["config_schema"]["required"] == ["condition"]
    assert nodes["sink.jdbc"]["outputs"] == []


def test_run_requires_publish(client, admin):
    file_id = _upload(client, admin, "orders.csv", CSV.encode(), "text/csv")
    resp = client.post("/api/pipelines", headers=admin, json={"name": "Orders", "spec": _pipeline_spec(file_id)})
    assert resp.status_code == 201, resp.text
    pipeline_id = resp.json()["id"]

    run = client.post(f"/api/pipelines/{pipeline_id}/run", headers=admin)
    assert run.status_code == 409


def test_validation_reports_cycles_unknown_types_and_upsert(client, admin):
    cyclic = _spec(
        nodes=[_node("a", "transform.filter", {"condition": "1 = 1"}), _node("b", "transform.filter", {"condition": "1 = 1"})],
        edges=[
            {"id": "e1", "source": "a", "target": "b"},
            {"id": "e2", "source": "b", "target": "a"},
        ],
        pipeline_id="cyclic_pipeline",
    )
    resp = client.post("/api/pipelines", headers=admin, json={"name": "Cyclic", "spec": cyclic})
    assert resp.status_code == 201
    result = client.post(f"/api/pipelines/{resp.json()['id']}/validate", headers=admin).json()
    assert result["valid"] is False
    assert any(e["code"] == "cycle" for e in result["errors"])

    bad_type = _spec(
        nodes=[_node("a", "transform.nope", {})],
        edges=[],
        pipeline_id="bad_type_pipeline",
    )
    resp = client.post("/api/pipelines", headers=admin, json={"name": "BadType", "spec": bad_type})
    assert resp.status_code == 201
    result = client.post(f"/api/pipelines/{resp.json()['id']}/validate", headers=admin).json()
    assert result["valid"] is False
    assert any(e["code"] == "unknown_node_type" for e in result["errors"])

    upsert = _spec(
        nodes=[
            _node("src", "source.file", {"format": "csv", "file_id": _upload(client, admin, "x.csv", CSV.encode(), "text/csv")}),
            _node("sink", "sink.jdbc", {"connection_id": "missing", "table": "t", "mode": "upsert"}),
        ],
        edges=[{"id": "e1", "source": "src", "target": "sink"}],
        pipeline_id="upsert_pipeline",
    )
    resp = client.post("/api/pipelines", headers=admin, json={"name": "Upsert", "spec": upsert})
    result = client.post(f"/api/pipelines/{resp.json()['id']}/validate", headers=admin).json()
    codes = {e["code"] for e in result["errors"]}
    assert "unknown_connection" in codes
    assert "upsert_needs_keys" in codes


def test_end_to_end_local_run(client, admin):
    file_id = _upload(client, admin, "orders.csv", CSV.encode(), "text/csv")
    created = client.post("/api/pipelines", headers=admin, json={"name": "Orders Daily", "spec": _pipeline_spec(file_id)})
    assert created.status_code == 201, created.text
    pipeline_id = created.json()["id"]

    valid = client.post(f"/api/pipelines/{pipeline_id}/validate", headers=admin).json()
    assert valid["valid"] is True, valid["errors"]

    published = client.post(f"/api/pipelines/{pipeline_id}/publish", headers=admin)
    assert published.status_code == 200, published.text
    assert published.json()["version"] == 2
    assert published.json()["dag_id"] == "pl_orders_daily"

    run_resp = client.post(f"/api/pipelines/{pipeline_id}/run", headers=admin)
    assert run_resp.status_code == 200, run_resp.text
    run = run_resp.json()
    assert run["status"] == "success", run
    assert run["success_count"] == 4

    detail = client.get(f"/api/runs/{run['id']}", headers=admin).json()
    statuses = {n["node_id"]: n["status"] for n in detail["nodes"]}
    assert statuses == {"src": "success", "filt": "success", "agg": "success", "sink": "success"}
    sink_node = next(n for n in detail["nodes"] if n["node_id"] == "sink")
    assert sink_node["rows"] == 2
    assert sink_node["schema"] and all("name" in c for c in sink_node["schema"])

    # artifacts/inputs exist on disk under runs/<pipeline>/<run>/sink
    from app.core.config import get_settings
    from app.core.storage import get_storage

    storage = get_storage()
    out_dir = sink_node["output_path"]
    parquet = storage.join(out_dir, "out", "data")
    assert storage.exists(parquet)
    df = pd.read_parquet(storage.to_local(parquet))
    assert len(df) == 2
    assert set(df["region"]) == {"JA", "SUM"}
    assert int(df["total"].sum()) == 650  # 150 + 300 (JA) + 200 (SUM)
    assert dict(zip(df["region"], df["total"])) == {"JA": 450, "SUM": 200}

    # preview works for a middle node and re-run produces a new run
    preview = client.get(f"/api/runs/{run['id']}/nodes/filt/preview", headers=admin)
    assert preview.status_code == 200
    body = preview.json()
    assert body["row_count"] == 3
    assert {"order_id", "region", "amount", "status"}.issubset(set(body["columns"]))

    retried = client.post(f"/api/runs/{run['id']}/retry", headers=admin)
    assert retried.status_code == 200
    assert retried.json()["id"] != run["id"]
    assert retried.json()["status"] == "success"


def test_excel_source_and_excel_sink(client, admin):
    import openpyxl

    wb = openpyxl.Workbook()
    ws = wb.active
    ws.title = "Sales"
    ws.append(["sku", "qty"])
    ws.append(["A1", 3])
    ws.append(["B2", 4])
    buffer = io.BytesIO()
    wb.save(buffer)
    file_id = _upload(client, admin, "sales.xlsx", buffer.getvalue(), "application/vnd.openxmlformats-officedocument.spreadsheetml.sheet")

    spec = _spec(
        nodes=[
            _node("src", "source.excel", {"file_id": file_id, "sheet": "Sales"}),
            _node("agg", "transform.aggregate", {"group_by": ["sku"], "aggregations": [{"column": "qty", "fn": "sum", "alias": "qty_total"}]}),
            _node("sink", "sink.excel", {"file_name": "result.xlsx", "sheet_name": "result"}),
        ],
        edges=[
            {"id": "e1", "source": "src", "target": "agg"},
            {"id": "e2", "source": "agg", "target": "sink"},
        ],
    )
    created = client.post("/api/pipelines", headers=admin, json={"name": "Excel Flow", "spec": spec})
    assert created.status_code == 201, created.text
    pipeline_id = created.json()["id"]

    valid = client.post(f"/api/pipelines/{pipeline_id}/validate", headers=admin).json()
    assert valid["valid"] is True, valid["errors"]
    assert client.post(f"/api/pipelines/{pipeline_id}/publish", headers=admin).status_code == 200

    run = client.post(f"/api/pipelines/{pipeline_id}/run", headers=admin)
    assert run.status_code == 200, run.text
    assert run.json()["status"] == "success", run.text

    detail = client.get(f"/api/runs/{run.json()['id']}", headers=admin).json()
    sink_node = next(n for n in detail["nodes"] if n["node_id"] == "sink")
    assert sink_node["status"] == "success"
    assert sink_node["rows"] == 2
    artifacts = client.get(f"/api/runs/{run.json()['id']}/artifacts", headers=admin).json()["artifacts"]
    assert any(a["filename"] == "result.xlsx" for a in artifacts)

    download = client.get(f"/api/runs/{run.json()['id']}/artifacts/download", headers=admin, params={"path": artifacts[0]["path"]})
    assert download.status_code == 200
    downloaded = io.BytesIO(download.content)
    wb2 = openpyxl.load_workbook(downloaded)
    ws2 = wb2["result"]
    assert ws2.max_row == 3  # header + 2 rows
    skus = {ws2.cell(row=r, column=1).value for r in (2, 3)}
    assert skus == {"A1", "B2"}


def test_connection_secret_not_in_spec(client, admin):
    resp = client.post(
        "/api/connections",
        headers=admin,
        json={
            "name": "Local PG",
            "kind": "postgres",
            "driver": "postgresql",
            "host": "127.0.0.1",
            "port": 1,
            "database": "nope",
            "user": "x",
            "password": "s3cr3t",
        },
    )
    assert resp.status_code == 201, resp.text
    conn = resp.json()
    assert conn["has_password"] is True
    assert "s3cr3t" not in json.dumps(conn)

    listed = client.get("/api/connections", headers=admin).json()
    assert all("s3cr3t" not in json.dumps(c) for c in listed)

    test = client.post(f"/api/connections/{conn['id']}/test", headers=admin)
    assert test.status_code == 200
    assert test.json()["ok"] is False  # unreachable port, but the endpoint answered


def test_role_permissions(client, viewer, admin):
    assert client.get("/api/pipelines", headers=viewer).status_code == 200
    created = client.post(
        "/api/pipelines",
        headers=viewer,
        json={"name": "Viewer Try", "spec": _spec(nodes=[], edges=[])},
    )
    assert created.status_code == 403
    # admin can still create
    assert client.post("/api/pipelines", headers=admin, json={"name": "Admin", "spec": _spec(nodes=[], edges=[])}).status_code == 201
