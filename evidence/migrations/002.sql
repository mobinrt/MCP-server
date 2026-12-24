CREATE EXTENSION IF NOT EXISTS vector;
ALTER TABLE evidence_v1.datasets
    ADD source_kind text NOT NULL DEFAULT 'csv',
    ADD generation bigint NOT NULL DEFAULT 1,
    ADD identity_column text DEFAULT 'external_id',
    ADD encoder text,
    ADD last_operation text,
    ADD archived boolean NOT NULL DEFAULT false,
    ADD published boolean NOT NULL DEFAULT false;
ALTER TABLE evidence_v1.documents ADD embedding vector;
ALTER TABLE evidence_v1.datasets ENABLE ROW LEVEL SECURITY;
ALTER TABLE evidence_v1.documents ENABLE ROW LEVEL SECURITY;
CREATE POLICY manage ON evidence_v1.datasets FOR ALL
    USING (current_user = 'evidence_writer');
CREATE POLICY visible ON evidence_v1.datasets FOR SELECT USING (published AND NOT archived);
CREATE POLICY manage ON evidence_v1.documents FOR ALL
    USING (current_user = 'evidence_writer');
CREATE POLICY visible ON evidence_v1.documents FOR SELECT USING
    (EXISTS (SELECT 1 FROM evidence_v1.datasets d WHERE d.name = dataset));
CREATE TABLE evidence_v1.schema_version (version integer PRIMARY KEY CHECK (version=2));
INSERT INTO evidence_v1.schema_version VALUES(2);
CREATE TABLE evidence_v1.tools (
    name text PRIMARY KEY CHECK (name IN ('weather','local_time')),
    audience text NOT NULL CHECK (audience IN ('reader','privileged')),
    units text NOT NULL CHECK (units IN ('celsius','fahrenheit'))
);
CREATE FUNCTION evidence_v1.changed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('evidence_catalog',TG_TABLE_NAME);
    RETURN NULL;
END $$;
CREATE TRIGGER dataset_change AFTER INSERT OR UPDATE OR DELETE ON evidence_v1.datasets
    FOR EACH STATEMENT EXECUTE FUNCTION evidence_v1.changed();
CREATE TRIGGER tool_change AFTER INSERT OR UPDATE OR DELETE ON evidence_v1.tools
    FOR EACH STATEMENT EXECUTE FUNCTION evidence_v1.changed();
