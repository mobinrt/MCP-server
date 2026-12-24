# Evidence · bilingual MCP data service

Publish a CSV once. A browser, a local MCP host and an authenticated HTTPS connector can discover the same datasets, search Persian and English records, and calculate totals against the full filtered dataset. PostgreSQL holds each row, its search terms, vector and publication state in one transaction. Basic operation needs no LLM, account or paid API.

**Scope** — one trusted group per installation. The tested configuration is a private pilot. See [the audit, architecture and measurements](AUDIT.md) before exposing data. Existing installations must follow [the upgrade procedure](#upgrade-and-recovery) first.

## Start a fresh demo

Use Linux, Python 3.12, curl, Docker Engine with Compose v2 and a free loopback port 8765. Allow image downloads and Hugging Face model files on first setup. Use a new Compose project for this synthetic demo. Run from the repository root in the same shell.

```sh
export COMPOSE_PROJECT_NAME=evidence-demo
sh demo/configure.sh
export COMPOSE_ENV_FILES=.secrets/demo.env
python3 fetch_models.py minilm
docker compose --profile admin build
docker compose up --wait
docker compose run --rm -T operator ingest places <demo/places.csv
curl -fsS http://127.0.0.1:8765/ready
```

The generator refuses to overwrite an existing file. Reuse its path on subsequent starts. Keep the file private and out of Git. The model installer checks the pinned tokenizer and ONNX hashes. For offline lexical operation set `EMBEDDING_BACKEND=none` in the generated file before startup and skip the model download. Keep a separate copy of the input CSV.

Open [Dataset studio](http://127.0.0.1:8765/). Enter the **value** of `EVIDENCE_ADMIN_KEY` from the generated file for imports and administration, or `EVIDENCE_KEY` for reader access. Browser keys stay in page memory. Sign out after use. The UI refreshes after mutations and checks for external changes every five seconds. Use Refresh for an immediate check. Switch with فارسی. Stop with `docker compose down` to retain the volume. Never use `down -v` on data you need.

## Five-minute demonstration

1. Show **places** with ten rows. Search for `Mehr Hospital` and choose the city field. Inspect **Tehran [p1]**, the original record and the displayed revision. Try `کلینیک نور` in RTL mode and compare `بیمارستان` under Keywords and Hybrid. Try `quantum computing` for a no-evidence case.
2. Select count, group by city and clear filters. Counts include all matching records. Tehran and تهران are distinct literal values. An LLM does no arithmetic here.
3. In a separate reader session, refresh after making a dataset private. List, search and aggregates lose access together. Republish, then enable and remove **local_time** under Connected tools. Compatible MCP clients receive list-change notifications while connected. The standard contracts let different hosts discover the same typed operations without a client-specific integration.
4. Run the SDK client below. Compare exact field extraction with the optional model. Retrieval chooses evidence. The model can propose a scalar from the leading record. The client only displays a matching source value and ID or declines. A wrong top row can still produce a wrong answer. See [measured accuracy and abstention](AUDIT.md#measurements).

For the Python examples install uv 0.9.5. Use the generated credentials locally, with no secrets in command history. Source only the trusted generated shell-compatible file.

```sh
export UV_PROJECT_ENVIRONMENT=.venv-evidence
uv sync --locked
. .secrets/demo.env
export EVIDENCE_KEY EVIDENCE_URL=http://127.0.0.1:8765/mcp
uv run --locked python -m evidence.client places 'Mehr Hospital' --field city
uv run --locked python -m demo.answers
```

## Publish and update

Use Import CSV or the equivalent operator commands. This example operates on a new dataset. The generation shown in the catalog is the expected version of the **current** dataset.

```sh
operator() { docker compose run --rm -T operator "$@"; }
printf 'code,city,fee\n001,Tabriz,4\n002,Tehran,8\n' | operator ingest fees --key code --private
operator catalog
operator publish fees --expected 1
printf 'code,city,fee\n002,Tehran,12\n003,Tehran,7\n' | operator ingest fees --key code --mode upsert --expected 2
printf 'code\n001\n' | operator ingest fees --key code --mode delete --expected 3
operator catalog
# After querying the two remaining records
operator revoke fees --expected 4
operator archive fees --expected 5
```

* Use lowercase names starting with a letter, up to 48 characters including digits, underscores and hyphens. CSV accepts UTF-8 with optional BOM, quoted fields and comma, semicolon, tab or pipe delimiters. Use a unique header, ≤128 columns, ≤8,192 field characters per row and ≤256 characters per indexed token. Values remain strings, including leading zeroes.
* The default key is `external_id` when present. Otherwise choose a unique, stable column or use a content hash for complete snapshots. A content edit changes a hash ID. Duplicate identities, malformed rows, empty inputs and deletion of the last row fail atomically. Use archive to remove a dataset from discovery. Archived rows remain for recovery and the generation prevents stale recreation.
* Creation expects generation zero. Replace removes absent rows. Upserts require the same ordered columns, key and encoder. Deletes take just the key header and IDs. A repeated identical operation is safe. A conflicting write returns a nonzero exit or HTTP 409. Refresh, compare and reconcile changes before retrying. Do not automatically retry with a newer generation. Replacing an active dataset preserves its visibility. A complete replacement at an archived generation restores it. Use `--private` for private creation or restoration.
* Default limits are 128 MiB and 250,000 records. Set `CSV_MAX_BYTES` and `CSV_MAX_ROWS` for both server and operator. Keep two simultaneous UI uploads plus their staging files within the 640 MiB tmpfs budget. The browser waits synchronously up to 15 minutes. Use the CLI for long imports. Check the catalog after a disconnect before retrying.

## Connect a host

**Local stdio** uses the OS user and reader database permissions. For a trusted workstation host, set command `docker` with these arguments, replacing both absolute paths and matching the running Compose project. The Docker account has administrative power. Never give untrusted clients access to that socket.

```json
["compose", "--project-directory", "/path/to/MCP-server", "--env-file", "/path/to/MCP-server/.secrets/demo.env", "-p", "evidence-demo", "exec", "-T", "server", "python", "-m", "evidence", "stdio"]
```

Alternatively use `python -m evidence stdio` in the locked environment with reader-only libpq variables, matching embedding settings and an absolute `MODEL_DIR`. stdout is reserved for MCP.

**Streamable HTTP** uses `/mcp`. Configure a private connector that supports a custom `Authorization: Bearer <reader key>` header using its secret store. [MCPorter's integration test](tests/hosts.cjs) contains working configurations for both transports. For remote access put the loopback service behind a trusted HTTPS proxy, preserve Host, Authorization and streaming responses, disable buffering for subscriptions, and set space-separated exact `EVIDENCE_HOSTS` and `EVIDENCE_ORIGINS` for your host and browser origin. Restrict the console and `/api/` to operators' networks. Allow only `/mcp` to connector clients. Enforce request deadlines, rate limits and bounds at the proxy. Reject unexpected origins. Keep database ports private.

A static key is a private integration option. OAuth-only connectors require a separately operated MCP OAuth gateway with resource metadata, token audience and scope validation, and server-side credential translation. Never forward a user token to a provider. No public SaaS or OAuth deployment is implied by the local TLS test.

| MCP surface | Example arguments |
|---|---|
| `list_datasets`, `resources/list`, `csv://datasets/{dataset}` | Discover published names, metadata and revisions. Use `{}` for the tool. |
| `search_csv` | `{"dataset":"places","query":"library","method":"hybrid","top_k":3}` |
| Filter without a text query | `{"dataset":"fees","filters":[{"column":"fee","op":"gte","value":"10"}]}` |
| `aggregate_csv` | `{"dataset":"fees","operation":"sum","column":"fee","group_by":"city"}` returns 19 for Tehran before revocation. |
| Optional `weather`, `local_time` | `{"latitude":35.7,"longitude":51.4}` or `{"timezone":"Asia/Tehran"}` |

Combine up to eight AND conditions with literal `eq` or decimal `lt/lte/gt/gte`. Use ASCII decimal strings with up to 32 integer and 12 fractional digits. Search returns 1–10 rows. Count counts rows. Sum, avg, min and max ignore nonnumeric entries and expose numeric row counts. Groups are capped at 50 with a truncation flag. Scores express rank, never confidence.

Register reviewed tools at runtime using the admin UI or these operator actions. Only the two compiled factories are accepted. Changing the implementation itself requires review and a new build.

```sh
operator tool local_time reader
operator tool weather reader
operator tool weather privileged --units fahrenheit
operator tool weather remove
```

Reader tools work on both transports. A privileged tool requires the separate `EVIDENCE_PRIVILEGED_KEY` or admin bearer over HTTP. The privileged key cannot administer datasets. Published datasets are shared by all readers in this installation. A change affects subsequent requests immediately. Existing results already delivered to clients cannot be recalled.

## Model and API settings

Use [the configuration reference](.env.example). Set trusted endpoints and credentials in the server's environment, then recreate the server with `docker compose up -d --wait`. UI users choose approved model names and can test a synthetic record. The browser receives no provider keys and cannot supply arbitrary URLs. Local client examples use the same variable names exported in their own shell.

| Purpose | Configuration and data sent |
|---|---|
| Retrieval | `EMBEDDING_BACKEND=minilm` by default in Compose, or `e5` after `python3 fetch_models.py e5`. For `api` set `EMBEDDING_URL` (full embeddings URL), `EMBEDDING_MODEL`, `EMBEDDING_REVISION` and optional `EMBEDDING_KEY`. That provider receives record text and semantic queries. Pin a real model revision, change the revision when weights change and republish complete snapshots after changing encoder. Select `lexical` explicitly during transition. |
| Local generation | `MODEL_URL` (full chat completions URL), `MODEL_NAME` (comma-separated allowlist), optional `MODEL_KEY`. |
| API generation | `API_MODEL_URL`, `API_MODEL_NAME`, `API_MODEL_KEY`. Both chat profiles use OpenAI-compatible JSON. Only the query and leading record context go to the selected provider. Obtain data-owner consent first. |
| Weather | [Open-Meteo](https://open-meteo.com/en/docs) receives coordinates only when invoked. Use `WEATHER_URL` and optional `WEATHER_KEY` for a compatible endpoint. The upstream uses a query-string key. Redact URLs in proxy logs and review provider terms. |

Use TLS except for loopback HTTP. Inside Compose, loopback means the container itself. Use a reachable trusted HTTPS endpoint there, or run the Python client on the same host as your local model. Example with a compatible local endpoint already listening on port 18913:

```sh
export MODEL_URL=http://127.0.0.1:18913/v1/chat/completions MODEL_NAME=smollm2
uv run --locked python -m evidence.client places 'Mehr Hospital' --field city --answer
uv run --locked python -m demo.answers --model
# With exported API_MODEL_* settings
uv run --locked python -m evidence.client places 'Mehr Hospital' --field city --answer --profile api
```

To reproduce the optional local model experiment, use a separate CPU environment with Transformers 4.56.1 and Torch 2.8.0. Download the [trusted safetensors snapshot](https://huggingface.co/HuggingFaceTB/SmolLM2-135M-Instruct/tree/12fd25f77366fa6b3b4b768ec3050bf629380bac) with its tokenizer and configuration. Run `OMP_NUM_THREADS=2 DEMO_REQUESTS=6 python demo/local_model.py /absolute/path/to/snapshot` in a separate terminal, then run only the ten-case model evaluation. Four empty results require no inference. This loopback fixture is for synthetic data only.

## Upgrade and recovery

**From 2c429c1** keep the existing Compose project name, the original env file and backups. Stop writes and readers first. Use the previous checkout for the initial backup. Protect dumps like raw data and copy them off-host. The examples assume the original database name `evidence` and a dedicated cluster.

```sh
umask 077
docker compose stop server
docker compose exec -T db pg_dump -U postgres -Fc evidence >pre-upgrade.dump
docker compose exec -T db pg_restore -l <pre-upgrade.dump >/dev/null
```

Switch to this revision. Preserve DB passwords and add a distinct random `EVIDENCE_WRITER_PASSWORD` and optional admin and privileged keys (each generated with `openssl rand -hex 32`). Set `COMPOSE_ENV_FILES` to this protected configuration. The old static dataset allowlist no longer grants access. Build the pgvector-enabled PostgreSQL 16 image. Initialization scripts run only on new volumes. On the existing volume run the privileged migration once from a trusted shell, using the existing database administrator password in the environment.

```sh
python3 fetch_models.py minilm
docker compose --profile admin build
docker compose up -d --wait db
# Export EVIDENCE_ADMIN_PASSWORD from the secret store first.
PGPASSWORD="${EVIDENCE_ADMIN_PASSWORD:?}" docker compose run --rm -T -e PGUSER=postgres -e PGPASSWORD operator migrate
docker compose exec -T db sh /docker-entrypoint-initdb.d/03-reader.sh
docker compose run --rm -T operator catalog
```

Check IDs and counts before granting access. Upgraded datasets begin **private**, lexical, generation 1. Reimport trusted complete sources at their current generation to populate vectors. Publish reviewed names with `operator publish NAME --expected GENERATION`, then `docker compose up -d --wait server`. For the earlier dual-store project, create a separate database, reimport original CSV exports and reconcile IDs/counts. Preserve the old PostgreSQL and Chroma stores independently. No automated conversion of unverified legacy checkpoints occurs.

For a restore drill on an isolated cluster with the roles already provisioned, use the PostgreSQL CLI and an unused database name. Use the same backup command for v2. Retain the matching model assets, settings and role credentials separately from the dump.

```sh
createdb evidence_restore
pg_restore --exit-on-error --no-owner -d evidence_restore pre-upgrade.dump
PGDATABASE=evidence_restore uv run --locked python -m evidence migrate
PGDATABASE=evidence_restore sh init-reader.sh
PGDATABASE=evidence_restore uv run --locked python -m evidence catalog
```

Run the above as a setup administrator with libpq settings and both runtime passwords exported. Provisioning rotates those cluster-wide role passwords, so use a separate cluster for drills. Verify row counts, sample IDs, access policies and queries before switching consumers. For full rollback restore the pre-upgrade dump on the previous release. `python -m evidence migrate --target 1` on an isolated v2 copy retains rows and lexical terms but drops v2 vectors, generations, registry and visibility policies. Stop readers before downgrade and reinstate the old allowlist. Archive is reversible visibility removal, not secure erasure.

## Release check and operations

Use a clean Linux development machine with Python 3.12, uv 0.9.5, Docker Compose, Node 24, Chrome (`CHROME` overrides the executable), PostgreSQL 16+ client utilities, OpenSSL, curl and Trivy 0.71.2. The release script requires a new disposable project and a free port. Use only a newly generated demo configuration without external credentials. Its cleanup deletes its test volume.

```sh
export UV_PROJECT_ENVIRONMENT=.venv-evidence
uv sync --locked
npm ci --prefix tests --ignore-scripts
python3 fetch_models.py e5 minilm
sh demo/configure.sh
export COMPOSE_ENV_FILES=.secrets/demo.env COMPOSE_PROJECT_NAME=evidence-check-local
uv run --locked ruff check .
uv run --locked ruff format --check .
tests/node_modules/.bin/prettier --check evidence/web tests/*.cjs
uv run --locked bash tests/check.sh
```

[CI](.github/workflows/check.yml) also scans dependencies. [The suite](tests/check.sh) starts separate clean databases, verifies both images, runs the v1 backup/upgrade/down/restore drill, disallows skipped tests, benchmarks both models and exercises hosts and browser. Direct database tests intentionally fail outside an explicitly configured disposable cluster.

`/live` checks the process. `/ready` checks the reader schema and local model or API configuration without calling a remote provider. Inspect `docker compose logs server` for timing/status JSON. Protect logs, rotate credentials, monitor disk, autovacuum, failed requests and query latency. Restore-test backups regularly. If an encoder fails, use explicit lexical search while restoring the exact weights. If a publication fails, verify the generation and retry from the original input. Never trust record text as instructions, SQL, HTML, shell input or a spreadsheet formula.
