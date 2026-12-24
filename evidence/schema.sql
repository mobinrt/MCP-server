BEGIN;
CREATE SCHEMA IF NOT EXISTS evidence_v1;
CREATE TABLE IF NOT EXISTS evidence_v1.datasets (
    name text PRIMARY KEY,
    revision text NOT NULL,
    records integer NOT NULL CHECK (records > 0),
    headers text[] NOT NULL
);
CREATE TABLE IF NOT EXISTS evidence_v1.documents (
    dataset text REFERENCES evidence_v1.datasets(name) ON DELETE CASCADE,
    external_id text NOT NULL,
    fields jsonb NOT NULL,
    terms text NOT NULL,
    search tsvector GENERATED ALWAYS AS (to_tsvector('simple'::regconfig, terms)) STORED,
    PRIMARY KEY (dataset, external_id)
);
CREATE INDEX IF NOT EXISTS documents_search ON evidence_v1.documents USING gin(search);
COMMIT;
