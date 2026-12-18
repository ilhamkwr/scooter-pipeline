#!/usr/bin/env bash
# Airflow 3 entrypoint: writes the SimpleAuthManager password file from env,
# migrates the DB and starts standalone (api-server + scheduler + dag-processor + triggerer).
set -euo pipefail

AIRFLOW_ADMIN_USER="${AIRFLOW_ADMIN_USER:-admin}"
AIRFLOW_ADMIN_PASSWORD="${AIRFLOW_ADMIN_PASSWORD:-admin}"
AIRFLOW_HOME="${AIRFLOW_HOME:-/opt/airflow}"
PWFILE="${AIRFLOW_HOME}/simple_auth_manager_passwords.json"

python3 - "$AIRFLOW_ADMIN_USER" "$AIRFLOW_ADMIN_PASSWORD" "$PWFILE" <<'PY'
import json, sys
user, pw, path = sys.argv[1], sys.argv[2], sys.argv[3]
with open(path, "w", encoding="utf-8") as f:
    json.dump({user: pw}, f)
print(f"[scooter] wrote SimpleAuthManager password file for {user}")
PY

export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_PASSWORDS_FILE="${PWFILE}"
export AIRFLOW__CORE__SIMPLE_AUTH_MANAGER_USERS="${AIRFLOW_ADMIN_USER}:admin"

airflow db migrate
exec airflow standalone
