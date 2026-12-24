#!/bin/sh
set -eu
psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" --dbname "$POSTGRES_DB" <<'SQL'
\getenv reader_password READER_PASSWORD
CREATE ROLE evidence_reader LOGIN PASSWORD :'reader_password';
GRANT USAGE ON SCHEMA evidence_v1 TO evidence_reader;
GRANT SELECT ON ALL TABLES IN SCHEMA evidence_v1 TO evidence_reader;
SQL
