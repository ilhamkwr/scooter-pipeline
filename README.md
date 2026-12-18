# Scooter Pipeline

**Visual data pipeline platform (Airflow + Spark).** Susun pipeline lewat UI drag-and-drop (ala Informatica / Azure Data Factory / NiFi), simpan sebagai **Pipeline Spec (JSON)** yang di-version, lalu compiler mengubahnya jadi **Airflow DAG** di mana **setiap node = 1 Airflow task = 1 Spark job**.

> Dokumen sumber: lihat [`docs/decisions.md`](docs/decisions.md) untuk setiap keputusan teknis,
> [`docs/progress.md`](docs/progress.md) untuk status per phase, dan
> [`docs/node-authoring-guide.md`](docs/node-authoring-guide.md) untuk menambah node baru.

## Fitur

- **Editor visual** (React + React Flow): palette node, canvas, config panel yang dibangun otomatis dari JSON Schema tiap node, autosave draft, validate, publish, run.
- **Node catalog pluggable** — source (PostgreSQL, Excel, CSV/JSON/Parquet, REST API, Delta), transform (select, filter, derive, cast, join, aggregate, union, sort, dedupe, window, SQL), quality (validate, profile), sink (PostgreSQL append/overwrite/upsert, Excel, Parquet, CSV/JSON, Delta).
- **Compiler Spec → Airflow DAG** (deterministic paths, tanpa XCom untuk data), schema propagation, validasi struktur + config.
- **Runner generik** `node_runner.py`: kontrak `--node-spec/--inputs/--output/--run-context`, output Parquet per port + `_meta.json` (rows, schema, durasi).
- **Run Monitor** per node: status, durasi, jumlah baris, log, preview data, download artifact (Excel/CSV).
- **Koneksi & file**: PostgreSQL connector + upload Excel/CSV, secret disimpan terenkripsi (dev) / Vault (prod).
- **Auth JWT + RBAC** (`viewer` / `editor` / `admin`) + audit log.

## Arsitektur singkat

```
React + React Flow ──REST──▶ FastAPI (spec, validator, compiler, connections, preview)
                                  │                       │
                                  ▼                       ▼
                            PostgreSQL              Airflow 3.x  ──▶ SparkSubmitOperator per node ──▶ Spark
                                                                                                        │
                                                                                                   MinIO / S3 (Parquet + _meta.json)
```

## Quickstart (Docker Compose)

```bash
cp .env.example .env
docker compose up -d --build
```

| Service | URL | Credentials |
|---|---|---|
| Frontend | http://localhost:3000 | `admin@scooter.local` / `admin12345` |
| Backend API / docs | http://localhost:8000/docs | JWT dari `/api/auth/login` |
| Airflow | http://localhost:8080 | `admin` / `admin` (lihat `.env`) |
| MinIO console | http://localhost:9001 | `minioadmin` / `minioadmin` |
| Spark master UI | http://localhost:8081 | – |
| PostgreSQL | localhost:5432 | `scooter` / `scooter` |

## Development lokal (tanpa Docker)

Butuh Python 3.11 + Java 17 untuk PySpark.

```bash
python3.11 -m venv .venv && .venv/bin/pip install -r backend/requirements.txt -r runner/requirements.txt
# runner tests (Spark lokal)
cd runner && ../.venv/bin/python -m pytest -q
# backend tests
cd backend && ../.venv/bin/python -m pytest -q
# backend dev (EXECUTION_BACKEND=local menjalankan tiap node sebagai Spark job subprocess)
cd backend && EXECUTION_BACKEND=local ../.venv/bin/uvicorn app.main:app --reload
# frontend
cd frontend && pnpm install && pnpm dev
```

## Struktur repo

```
scooter-pipeline/
├── backend/          FastAPI + SQLAlchemy + Alembic (spec, validator, compiler, runs, connections, files)
├── runner/           node_runner.py + package scooter_nodes (dipakai bersama backend)
├── frontend/         React + TypeScript + React Flow + Tailwind
├── airflow/          Dockerfile + dags/generated (hasil compiler) + plugins
├── deploy/           Helm chart + manifest Kubernetes (Spark Operator)
├── docs/             decisions, progress, node authoring guide, architecture
├── docker-compose.yml
└── .github/workflows/ci.yml
```

## Roadmap

Lihat [`docs/progress.md`](docs/progress.md). Phase 0–4 dibangun di repo ini; Phase 5–6 (OIDC/Keycloak, Vault produksi, observability penuh, `fused`, streaming) dicatat sebagai pekerjaan lanjutan di `docs/decisions.md`.
