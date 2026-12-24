#!/bin/sh
# Generate a new local demo configuration without overwriting existing credentials.
set -eu
umask 077
mkdir -p .secrets
set -C
python3 - <<'PY' >.secrets/demo.env
from secrets import token_hex
for key in ("EVIDENCE_ADMIN_PASSWORD", "EVIDENCE_READER_PASSWORD", "EVIDENCE_WRITER_PASSWORD","EVIDENCE_ADMIN_KEY","EVIDENCE_PRIVILEGED_KEY","EVIDENCE_KEY"):
    print(f"{key}={token_hex(32)}")
print("EMBEDDING_BACKEND=minilm")
print("EVIDENCE_PORT=8765")
PY
