#!/bin/bash
# Privileged, isolated CI cluster only. Never reuse an existing database.
set -euo pipefail
test "${PGDATABASE-}" = evidence_test && test "${RUN_INTEGRATION-}" = 1 || exit 2
echo "56c13b96d25b5a765f65aec286fee0c35c6aba34917fa76f3e2891ed9e436c0f  evidence/migrations/001.sql" | sha256sum -c -
tmp=$(mktemp -d)
export PGDATABASE="recovery_$$"
createdb "$PGDATABASE"
trap 'if [[ ${upgrade-} == yes ]]; then dropdb "upgrade_$$"; fi; dropdb --if-exists "recovery_$$"; if [[ ${restored-} == yes ]]; then dropdb "restored_$$"; fi; rm -f "$tmp"/{v1,v2}.dump; rmdir "$tmp"' EXIT
psql -X -v ON_ERROR_STOP=1 -f evidence/migrations/001.sql
psql -X -v ON_ERROR_STOP=1 <<'SQL'
INSERT INTO evidence_v1.datasets VALUES('legacy','original',1,ARRAY['external_id','title']);
INSERT INTO evidence_v1.documents(dataset,external_id,fields,terms) VALUES('legacy','001','{"title":"museum"}','museum');
SQL
pg_dump -Fc >"$tmp/v1.dump"
# Upgrade a restored copy, preserving the original v1 database.
export PGDATABASE="upgrade_$$"
createdb "$PGDATABASE"
upgrade=yes
pg_restore --exit-on-error --no-owner -d "$PGDATABASE" "$tmp/v1.dump"
python -m evidence migrate
python -m evidence migrate
python -m evidence migrate --target 1
test "$(psql -XAtc "select fields->>'title' from evidence_v1.documents where external_id='001'")" = museum
python -m evidence migrate
sh init-reader.sh
python -m evidence publish legacy --expected 1
export EMBEDDING_BACKEND=minilm
python -m evidence ingest places <demo/places.csv
pg_dump -Fc >"$tmp/v2.dump"
export PGDATABASE="restored_$$"
createdb "$PGDATABASE"
restored=yes
pg_restore --exit-on-error --no-owner -d "$PGDATABASE" "$tmp/v2.dump"
python - <<'PY'
from evidence import store
assert store.metadata("places").records==10
assert store.search("places","Mehr Hospital",1,"hybrid").hits[0].external_id=="p1"
assert store.search("legacy","museum",1).hits[0].external_id=="001"
with store.connect() as conn:
    assert conn.execute("select current_user,count(embedding) from evidence_v1.documents").fetchone()==("evidence_reader",10)
print("Upgrade, downgrade and restored hybrid search passed")
PY
