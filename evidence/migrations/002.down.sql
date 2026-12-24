-- Stop v2 readers first. Keep original IDs, fields and lexical index.
DROP POLICY visible ON evidence_v1.documents;
DROP POLICY manage ON evidence_v1.documents;
DROP POLICY visible ON evidence_v1.datasets;
DROP POLICY manage ON evidence_v1.datasets;
ALTER TABLE evidence_v1.documents DISABLE ROW LEVEL SECURITY;
ALTER TABLE evidence_v1.datasets DISABLE ROW LEVEL SECURITY;
ALTER TABLE evidence_v1.documents DROP COLUMN embedding;
ALTER TABLE evidence_v1.datasets DROP COLUMN source_kind, DROP COLUMN generation, DROP COLUMN identity_column,
    DROP COLUMN encoder, DROP COLUMN last_operation, DROP COLUMN archived, DROP COLUMN published;
DROP TABLE evidence_v1.schema_version;
DROP TRIGGER dataset_change ON evidence_v1.datasets;
DROP TABLE evidence_v1.tools;
DROP FUNCTION evidence_v1.changed();
