# Decisions Log

Setiap keputusan teknis yang tidak ditentukan penuh oleh brief dicatat di sini (aturan §14.5).

## D-001 — Auth: JWT email/password untuk MVP, OIDC/Keycloak menyusul
Brief menyebut OIDC (Keycloak) untuk produksi. Untuk MVP dipilih **JWT HS256 + password hash PBKDF2-SHA256**
(stdlib, tanpa dependency berat) supaya `docker compose up` tidak butuh service Keycloak.
Kontrak token (`Authorization: Bearer <jwt>`) sama dengan hasil OIDC; realm Keycloak bisa ditambahkan di Phase 5
dengan menjaga klaim `sub`, `email`, `role`, `workspace_id`.

## D-002 — Dua execution backend: `airflow` (default compose) dan `local` (dev/test)
- `EXECUTION_BACKEND=airflow`: publish → compiler menulis DAG → Airflow menjadwalkan → `SparkSubmitOperator` per node.
- `EXECUTION_BACKEND=local`: API menjalankan **satu subprocess `node_runner.py` per node** secara berurutan sesuai topological order.
  Ini tetap memenuhi kontrak "1 node = 1 Spark job" dan dipakai untuk test end-to-end tanpa cluster Airflow.
Mode dipilih lewat env; tidak ada jalur kode node yang berbeda di kedua mode.

## D-003 — Spark 3.5.7, Airflow 3.4.1, provider apache-spark 6.4.0
Versi dicek ke PyPI saat setup (Airflow 3.4.1, pyspark 4.3.0, provider 6.4.0).
Dipilih **PySpark 3.5.7** karena kompatibilitas Delta Lake dan ekosistem connector lebih matang,
dan memenuhi rentang brief (Spark 3.5+/4.x). Upgrade ke 4.x = ganti pin di `runner/requirements.txt` + image.
Airflow dipin ke 3.4.1 (DAG memakai `from airflow.sdk import DAG`, API `/api/v2`).

## D-004 — Eksekusi node: `materialized` per port
Output tiap node ditulis ke `<STORAGE_ROOT>/runs/<pipeline_id>/<run_id>/<node_id>/<port>/` dalam format Parquet
(kecuali artifact sink, mis. `.xlsx`/`.csv`). Metadata di `<...>/<node_id>/_meta.json`.
Mode `fused` belum diimplementasikan (Phase 6).

## D-005 — Path deterministik, tanpa XCom untuk data
Compiler menurunkan path input tiap node dari `(pipeline_id, run_id, source_node, source_port)`.
XCom hanya tidak dipakai sama sekali; `run_id` diakses dari template `{{ run_id }}` Airflow.

## D-006 — Output `sink.excel` & `sink.file` + download
File artifact ditulis ke storage dan didaftarkan di `_meta.json` (`artifacts`). API mengekspos
`GET /api/runs/{run_id}/artifacts/{path}` yang membaca storage. Untuk storage lokal dev (`file://`), path di-resolve terhadap `STORAGE_ROOT`.

## D-007 — Secret koneksi
Dev: field secret disimpan **terenkripsi Fernet** (`SECRET_KEY`) di kolom `connections.secret_encrypted`; tidak pernah masuk Pipeline Spec.
Interface `SecretStore` punya implementasi `FernetSecretStore`; adapter Vault (Phase 5) cukup menambah class baru.
Spec hanya menyimpan `connection_id`.

## D-008 — `sink.jdbc` upsert via staging table
Spark JDBC tidak punya upsert. Implementasi: tulis ke `<table>_stg_<run_id>` (Spark overwrite), lalu satu transaksi
`INSERT ... SELECT ... ON CONFLICT (<keys>) DO UPDATE SET ...` via `psycopg`, lalu `DROP TABLE` staging.
Mode `overwrite` = `TRUNCATE` + insert (bukan DROP TABLE) lewat `mode=overwrite` Spark dengan `truncate=true`.

## D-009 — Excel
`source.excel`: pandas + openpyxl → `spark.createDataFrame` (butuh pyarrow). Batas default 100 MB (`max_size_mb`).
`sink.excel`: dikumpulkan ke pandas; baris > 1.048.575 → gagal dengan pesan jelas, atau `on_overflow=split` menulis beberapa sheet.
Sesuai brief: untuk data besar, arahkan ke PostgreSQL/Parquet.

## D-010 — Incremental / watermark
`source.jdbc` dan `source.file` mendukung `incremental: {column, initial_value}`. Watermark disimpan di
`<STORAGE_ROOT>/watermarks/<pipeline_id>/<node_id>.json` dan di-update runner setelah node sukses.

## D-011 — Frontend
Vite + React 18 + TypeScript + `@xyflow/react` (React Flow v12) + Zustand + TanStack Query + Tailwind v4.
Form config memakai `@rjsf/core` secara langsung (tanpa shadcn/ui) agar jumlah dependency kecil dan form tetap
dibangun dari JSON Schema. Styling warna memakai token Tailwind sendiri.

## D-012 — Storage abstraction
`LocalStorage` (`file://<dir>`) untuk test/dev dan `S3Storage` (`s3a://<bucket>`) untuk MinIO/S3.
Kode node hanya memanggil helper `resolve_upload()` / `write_bytes()` / `artifact_path()`.

## D-013 — Preview
Preview menjalankan rantai node dari source hingga node target dalam satu Spark session **terpisah**
(`node_runner.py preview`) dengan `limit` default 100. Di Airflow mode produksi ini dijalankan oleh worker preview
(Phase 4); di dev oleh API via subprocess. Preview tidak menulis ke storage run.

## D-014 — `source.delta` / `sink.delta`
Diimplementasikan sebagai connector tipis di atas `delta-spark`. Jika package/jars tidak tersedia di runtime,
node gagal dengan pesan jelas berisi instruksi instalasi. Delta tidak termasuk dependency default MVP.

## D-015 — `transform.python`
Tidak diimplementasikan (dilarang `eval`/`exec`; Phase 6 sandbox). Node ini tidak muncul di catalog.
