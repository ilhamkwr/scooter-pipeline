#!/bin/bash
# Creates the extra airflow database on first postgres boot.
set -e
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<-EOSQL
    SELECT 'CREATE DATABASE ${POSTGRES_AIRFLOW_DB:-airflow}'
    WHERE NOT EXISTS (SELECT FROM pg_database WHERE datname = '${POSTGRES_AIRFLOW_DB:-airflow}')\gexec
EOSQL
