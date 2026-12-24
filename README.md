# CSV evidence over MCP

A read-only MCP service for small curated datasets. Search English or Persian records, inspect the matched fields and cite a stable ID plus the snapshot hash. PostgreSQL handles ranking and publication. Only the optional host client talks to a language model.

See [AUDIT.md](AUDIT.md) for the baseline, decisions, benchmark, threat model and release limits. The interface changed from the learning project. Use a fresh database and keep the original data intact.

## Run the demo

Use Linux, Python 3.12, uv 0.9.5 and Docker Compose v2 or newer. Run from the repository root in a fresh shell. The first build needs internet access. No model or vendor account is required.

~~~sh
# Once per installation. Do not regenerate passwords for an existing volume.
sh demo/configure.sh
export COMPOSE_ENV_FILES=.secrets/demo.env
docker compose --profile admin build
docker compose up --wait
docker compose run --rm -T operator ingest places < demo/places.csv
curl -fsS -o /dev/null -w '%{http_code}\n' http://127.0.0.1:8765/ready

# Keep any legacy .venv untouched
export UV_PROJECT_ENVIRONMENT=.venv-evidence
uv sync --locked
. .secrets/demo.env
export EVIDENCE_KEY EVIDENCE_URL="http://127.0.0.1:$EVIDENCE_PORT/mcp"
uv run --locked python -m evidence.client places 'كلينيك نور'
uv run --locked python benchmark.py
~~~

Expect HTTP 204, tools list_datasets and search_csv, and p3 with the original Persian name. The benchmark checks the sample revision. Reopen a shell by repeating the exports and sourcing the demo file. For older Compose releases replace COMPOSE_ENV_FILES with the global option `docker compose --env-file .secrets/demo.env` on each command. Existing exported environment variables override files. Keep this configuration local, mode 0600. Use a secret manager for real installations.

### Five-minute presentation

1. Show discovery and the generated JSON schemas with an MCP inspector or the contract test in tests/test_service.py. Tools-only hosts can call list_datasets with {}. Resource-aware hosts can read `csv://datasets/places`. The same server supports a subprocess or an HTTP connector. The host needs neither SQL nor a bespoke REST adapter.
2. Send `{"dataset":"places","query":"Shiraz library","top_k":2}` to search_csv. Compare p2 and its score with the source row. Scores order matches within the query and are not probabilities. Try “drugstore” to demonstrate vocabulary mismatch.
3. Run `curl -i -X POST http://127.0.0.1:8765/mcp` without a key (401). Try another dataset with the client (unavailable). Repeat ingestion and compare hashes. Run the crash test below to show why atomic replacement matters.
4. Run the benchmark and contrast exact ID retrieval with the separate dense experiment. Explain that these are ten synthetic rows and fourteen labeled queries. The measured latency includes the client, transport, service and DB, excluding generation.
5. Optionally add --answer. The model sees only the question and up to three retrieved records with provenance. It generates prose and cannot call tools in this client. Compare the citations with the rows. A real small model gave a wrong uncited answer in testing. The client now withholds missing or unknown citations. A valid reference alone does not establish truth.

### Connect a host

HTTP clients need Streamable HTTP at /mcp and support for an Authorization header containing `Bearer <EVIDENCE_KEY>`. Configure the token in the host's secret store. HTTP binds to loopback by default. For remote use terminate TLS at a trusted proxy, preserve the Authorization and MCP headers, set EVIDENCE_HOSTS to the space-separated exact public Host values including nondefault ports, and set EVIDENCE_ORIGINS only for trusted browser origins with scheme. Keep the upstream private. Enforce body and connection deadlines, per-client rate limits, access-log redaction and restricted probe access there. Browser CORS and OAuth discovery are not included. Do not use this private-key profile for an OAuth-only connector.

For a local stdio host using the same Compose database, use this configuration with absolute paths and a running stack. No bearer key is required over the trusted child process. Docker access is privileged. Only use this option with a trusted host.

~~~json
{
  "mcpServers": {
    "evidence": {
      "command": "docker",
      "args": ["compose", "--project-directory", "/absolute/project", "--env-file", "/absolute/project/.secrets/demo.env", "exec", "-T", "server", "python", "-m", "evidence", "stdio"]
    }
  }
}
~~~

Without Docker, set libpq PGHOST, PGPORT, PGDATABASE, PGUSER and PGPASSFILE as appropriate. Use a separate empty UTF-8 PostgreSQL 16 database. As owner run `uv run --locked python -m evidence migrate`, then `uv run --locked python -m evidence ingest places < demo/places.csv`. Grant a separate login USAGE on evidence_v1 and SELECT on its two tables (see init-reader.sh). Switch to this login. Set EVIDENCE_DATASETS=places and unset EVIDENCE_URL. Run the same client command for stdio, or point a host at the absolute virtualenv Python executable with args ["-m","evidence","stdio"] and cwd set to the project. Set a random EVIDENCE_KEY and run `python -m evidence http` from the virtualenv for HTTP. The application reads process variables only.

### Optional generation

Set MODEL_URL to a trusted full OpenAI-compatible chat completions URL, MODEL_NAME to the installed model or API identifier, and MODEL_KEY only for the endpoint that issued it. For private PKI set MODEL_CA_FILE to the CA bundle. Plain HTTP is limited to loopback. No redirects. The optional client sends record fields off-machine if you select an external provider. Get data owner approval first. Never reuse the MCP key.

~~~sh
# Example for an existing local compatible runtime
unset MODEL_KEY
export MODEL_URL=http://127.0.0.1:11434/v1/chat/completions
export MODEL_NAME=your-installed-model
uv run --locked python -m evidence.client places 'Which city has Mehr Hospital?' --answer
~~~

To repeat the small-model experiment, run demo/local_model.py with a trusted local HuggingFaceTB/SmolLM2-135M-Instruct snapshot (12fd25f77366fa6b3b4b768ec3050bf629380bac, safetensors) in a separate Transformers environment. Use port 18913 in the example and MODEL_NAME=smollm2. The loopback fixture exits after one request. The historical experiment used Transformers 4.56.1 and Torch 2.8.0. Keep experimental ML dependencies out of the service and use patched versions. demo/compare_e5.py uses a locally cached intfloat/multilingual-e5-base revision pinned in that script with sentence-transformers (measured with 5.1.0). Run from the project root with OMP_NUM_THREADS=2.

## Data and operations

* Ingest trusted complete UTF-8 comma-separated CSV on stdin, optional BOM, 2–32 unique named headers (≤64 characters), including unique nonempty external_id (≤128 characters). IDs stay strings. No blank records. Up to 8 MiB, 10,000 rows, 4,096 characters per row and 256 characters per normalized term. At least one searchable non-ID field per row. All fields are returned. Remove sensitive columns before loading.
* Dataset names match `^[a-z][a-z0-9_-]{0,47}$`. Set EVIDENCE_DATASETS to a comma-separated allowlist of up to 50 names and recreate the server after changing it. Ingesting a name does not authorize it. One key grants the entire allowlist. Use separate deployments and databases across trust boundaries.
* A changed snapshot replaces that dataset, including removal of omitted records. Empty snapshots fail. To retire a dataset remove it from the allowlist. For recovery reimport the last approved CSV. Serialize upstream versions in order. An advisory transaction lock serializes publication, but an older queued snapshot can still win if submitted late. Retry only the intended full snapshot after a transient failure.
* For migration, freeze legacy writes and back up the original DB, CSVs and stopped Chroma directory together. Reimport trusted sources into a fresh database. Compare row counts, distinct IDs, SHA-256 and representative answers before switching hosts. If CSVs are missing, recover and review them from the legacy backup first. No automated inference of old file ownership. Roll back by restoring the old host configuration and original isolated stack at the pinned commit. Do not expose its unauthenticated endpoints publicly.
* Back up with `docker compose exec -T db pg_dump -U postgres -Fc -n evidence_v1 evidence > snapshot.dump` to a protected location outside Git. Restore to a new empty database using `pg_restore -e --no-owner --no-acl -d NEW_DB snapshot.dump`, reapply reader grants, compare counts and rerun searches. Keep source snapshots and credentials separately. Compose init scripts run only on a fresh volume. Rotate DB login passwords in PostgreSQL before updating configuration. Rotate the HTTP key by replacing it and recreating the server and clients.
* Check /live (process), /ready (schema and read access, even if empty), `docker compose ps` and `docker compose logs --tail 50 server`. Search events log status and elapsed milliseconds to stderr. Keep database and proxy logs protected. Confirm allowed names and role grants for missing results. Stop using `docker compose down` without -v to retain the volume.

## Development

~~~sh
export UV_PROJECT_ENVIRONMENT=.venv-evidence
uv sync --locked
uv run --locked ruff check .
uv run --locked ruff format --check .
uv run --locked pytest -q
~~~

Integration tests skip unless PGDATABASE=evidence_test. Use only a disposable local owner database with that name, configured through libpq. For example, on a local development cluster with database creation rights run `createdb evidence_test` once then `PGDATABASE=evidence_test uv run --locked pytest -q`. Tests replace the visible and hidden fixtures. Use -k crash for the forced-exit test. CI runs both transports, TLS fixture, dependency audit and a Compose demo on a fresh runner. No release or deployment automation.
