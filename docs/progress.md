# Progress

Diperbarui di akhir tiap phase. Acceptance check harus lulus sebelum phase ditandai selesai.

## Phase 0 — Fondasi
- [x] Struktur monorepo (backend, runner, frontend, airflow, deploy, docs)
- [x] `docker-compose.yml`: PostgreSQL, MinIO, Airflow, Spark master+worker, backend, frontend
- [x] `.env.example`, Dockerfile per service
- [ ] `docker compose up` full stack (belum dijalankan — butuh Docker Desktop + image build, catatan di bawah)
- [ ] DAG demo sukses di Airflow (mode Airflow belum diuji)

## Phase 1 — Runner + node pertama
- [x] Katalog node pluggable: source.file/excel/jdbc/rest_api/delta, transform select/filter/derive/cast/join/aggregate/union/sort/dedupe/window/sql, quality profile/validate, sink parquet/file/excel/jdbc/delta
- [x] `node_runner.py` CLI: `run`, `preview`, `catalog`; exit non-zero + `_meta.json` status=failed saat node gagal
- [x] Runner unit test (18 passed): node-level + CLI contract (execute/preview/failure meta)

## Phase 2 — Compiler + API + eksekusi lokal
- [x] FastAPI: auth/RBAC, pipeline CRUD + version, validator, compiler Spec→DAG, preview, runs, connections, files
- [x] Executor lokal: subprocess `node_runner.py` per node, parquet antar-node, metadata RunNode (status/rows/schema/log/artifacts)
- [x] E2E API test (8 passed): upload → publish → run → sink parquet/excel, download artifact, retry, validation error (cycle/unknown type/upsert)

### Catatan verifikasi (2026-12-19)
- `backend`: `.venv/bin/python -m pytest tests -q` → **8 passed**
- `runner`: `.venv/bin/python -m pytest tests -q` → **18 passed**
- Bug yang diperbaiki di fase ini: file id vs storage dir, `_meta.json` lewat `file://`, sink rows/schema/artifacts, join same-name key, dedupe keep-last, quality null handling, preview CLI flag.
- Belum: mode Airflow (`SparkSubmitOperator`), docker compose up, frontend editor, GitHub push (belum ada `gh auth`/SSH key).

## Phase 3 — Frontend editor
-

## Phase 4 — Katalog node penuh + preview
-

## Phase 5 — Hardening
-
