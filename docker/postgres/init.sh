#!/bin/bash
# Exécuté une seule fois, à la création du volume : un rôle et une base par service.
set -euo pipefail

: "${AIRFLOW_DB_PASSWORD:?}" "${MLFLOW_DB_PASSWORD:?}" "${SUPERSET_DB_PASSWORD:?}"
: "${PUBLISHER_DB_PASSWORD:?}" "${BI_DB_PASSWORD:?}"

sql() { psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" "$@"; }

for service in airflow mlflow superset; do
  variable="${service^^}_DB_PASSWORD"
  sql --dbname postgres -v password="${!variable}" <<SQL
CREATE ROLE $service LOGIN PASSWORD :'password';
CREATE DATABASE $service OWNER $service;
SQL
done

# publisher écrit la base de restitution ; bi_reader (Superset) ne fait que lire.
sql --dbname postgres -v publisher="$PUBLISHER_DB_PASSWORD" -v reader="$BI_DB_PASSWORD" <<'SQL'
CREATE ROLE publisher LOGIN PASSWORD :'publisher';
CREATE ROLE bi_reader LOGIN PASSWORD :'reader';
CREATE DATABASE serving OWNER publisher;
REVOKE CONNECT ON DATABASE serving FROM PUBLIC;
GRANT CONNECT ON DATABASE serving TO bi_reader;
SQL
sql --dbname serving <<'SQL'
CREATE SCHEMA mart AUTHORIZATION publisher;
GRANT USAGE ON SCHEMA mart TO bi_reader;
ALTER DEFAULT PRIVILEGES FOR ROLE publisher IN SCHEMA mart GRANT SELECT ON TABLES TO bi_reader;
SQL
