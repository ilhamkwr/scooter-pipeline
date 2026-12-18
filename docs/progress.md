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
- Belum: mode Airflow (`SparkSubmitOperator`), docker compose up, GitHub push (belum ada `gh auth`/SSH key).

## Phase 3 — Frontend editor
- [x] Vite + React + React Flow (`@xyflow/react`): palette (23 node, per kategori), canvas, drag & click, koneksi antar-node
- [x] Config panel schema-driven dari `/api/nodes/catalog` (string/number/enum/array/object/array-of-objects), upload file untuk `source.file`, pilih connection
- [x] Simpan draft (POST/PUT), validasi, publish, jalankan dari toolbar
- [x] Run drawer: status per node (rows), preview tabel, logs, download artifact, retry
- [x] `frontend/Dockerfile` + nginx (proxy `/api` → backend) untuk compose
- [x] Diverifikasi di browser: login → daftar pipeline → buka `orders_demo2` (4 node) → Jalankan → success ~21s → preview (JA 450/2, SUM 200/1) → logs node

### Catatan verifikasi (2026-12-19)
- Alur UI diuji dengan browser nyata: login, buka pipeline, klik Jalankan, tunggu status success, tab Preview menampilkan tabel agregasi, tab Logs menampilkan log node_runner + Spark.
- Backend: run draft diizinkan saat `EXECUTION_BACKEND=local` (Airflow tetap butuh published); `log_tail` tidak ditimpa kosong saat sync meta.
- Belum: mode Airflow, `docker compose up` penuh (termasuk build image frontend), push GitHub (perlu `gh auth`/SSH key).
- Refinement UI: arah `industrial-workbench` dicatat di `DESIGN.md`; palet mineral-paper/charcoal dengan aksen kiln-orange, category labels teks, canvas tanpa grid, dan editor reflow mobile.
- Acceptance redesign: `npm run build` berhasil; browser cek 1440px dan 390px tanpa horizontal overflow; select/close config dan Validasi menghasilkan status `Valid. 0 peringatan`; contrast pasangan inti 5.02:1 hingga 13.46:1.

## Phase 4 — Katalog node penuh + preview
-

## Phase 5 — Hardening
-
