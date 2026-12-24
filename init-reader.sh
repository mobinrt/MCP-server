#!/bin/sh
# Provision after migration, with a privileged connection and secrets in env.
set -eu
PGDATABASE="${PGDATABASE:-${POSTGRES_DB:-evidence}}" PGUSER="${PGUSER:-${POSTGRES_USER:-postgres}}" psql -v ON_ERROR_STOP=1 <<'SQL'
\getenv reader_password EVIDENCE_READER_PASSWORD
\getenv writer_password EVIDENCE_WRITER_PASSWORD
SELECT 'CREATE ROLE evidence_reader LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='evidence_reader') \gexec
SELECT 'CREATE ROLE evidence_writer LOGIN' WHERE NOT EXISTS (SELECT FROM pg_roles WHERE rolname='evidence_writer') \gexec
ALTER ROLE evidence_reader PASSWORD :'reader_password';
ALTER ROLE evidence_writer PASSWORD :'writer_password';
GRANT USAGE ON SCHEMA evidence_v1 TO evidence_reader,evidence_writer;
GRANT SELECT ON evidence_v1.datasets,evidence_v1.documents,evidence_v1.tools TO evidence_reader,evidence_writer;
GRANT INSERT,UPDATE,DELETE ON evidence_v1.datasets,evidence_v1.documents,evidence_v1.tools TO evidence_writer;
SQL
