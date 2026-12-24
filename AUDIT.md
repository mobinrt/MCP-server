# CSV evidence service | decision record, 24 December 2026

**Current verdict** — verified for a supervised single-group installation and academic demonstration. Public production approval requires site-specific validation. [Current architecture](#current-design) · [Results](#measurements) · [Runbook](README.md)

## Baseline and priority

Clean main at 229d4d790c012f69eeb4b43f739d9920612c5d67, 87 tracked paths. References below are relative to that commit. Reproduce in a separate git archive, Python 3.12.3 with the existing environment, without copying private .env or starting legacy stores. python -m pytest -q stopped at collection (src/tests/test_fastmcp_smoke.py:2 imports absent csv_rag_tool and weather_tool). python main.py logged SDK registration then exited (main.py:10 defines a factory only). This does not test the FastMCP CLI. csv_rag_test.py is a write-capable manual example with no tracked input. No live legacy DB, broker, model or weather calls were made. Remaining baseline findings are code inspection.

* **P0 isolation and correctness.** src/app/tool/init_tools.py:36–91 registers DB-driven names on startup and duplicates registry.py:90–101 registrations. Empty registry means no CSV entry. Every entry takes opaque args, no server authorization, some expose tool_name. dispatcher.py logs payloads. settings.py:14 defaults a key to changeme. SQL echo in src/config/db.py:18, stdout prints and raw exceptions can disclose content or break stdio. The FastAPI shim calls missing Registry.call. agent.py:58,126,186 hardcodes HTTP and Ollama and relies on generated JSON. Client filtering cannot enforce access.
* **P0 persistence.** Under src/app/tool/tools/rag, loader.py streams BOM-aware CSV but does not validate shape. managers/file_manager.py detects changed hashes. rag.py:122–163 exits the lock before scanning and can mark partial work done. managers/ingest_manager.py:45–68 counts from the checkpoint instead of skipping input. Lines 200–310 advance on failures, compare chunk hashes against row hashes and commit separately from Chroma. crud/crud_row.py:24–45 keys on checksum rather than dataset and stable ID. Changed and removed rows lack reconciliation. 800/64 character chunks have deterministic IDs but lack dataset metadata. services/embedding.py normalizes vectors without explicit E5 query/passage prefixes. No measured quality. managers/query_manager.py:45–130 can block on synchronous fallback, give inconsistent fields, repeat rows or hide failure as empty results.
* **P0 operations.** Both alembic/versions revisions are pass. Compose maps 8000 while serving 8001, exposes DB and Redis, shares embedded Chroma across processes and lacks readiness. Dockerfile copies a broad build context. chroma_data/chroma.sqlite3 is tracked despite ignores. Treat history as sensitive pending owner review. README and doc/DEVELOPMENT.MD describe intended scaling and tests, not evidence. pyproject, UTF-16 requirements and lock duplicate dependency management including GPU, orchestration and web stacks. src/services/worker.py has renewable locks but adapters/celery.py waits for results and uses run_tool_task, not the separate ingest task. Lazy wrappers, globals, singleton sessions and repeated factories complicate lifecycle.

| Legacy surface | Actual behavior and decision |
|---|---|
| csv_rag and per-file names | Query and top_k lack limits. rag.py:run never passes a filter to the shared retriever. Replace all with search_csv(dataset,query,top_k) plus list_datasets for tools-only clients. Typed, bounded, read-only, scoped by server allowlist. |
| *.ingest_folder | Same dispatcher as query, in-process run never calls ingest_folder. A working remote path would grant filesystem and write access. Move to trusted operator stdin snapshot CLI. |
| weather | weather/weather.py:49–96 fuzzy Iran city lookup, billable/network side effect, upstream body in errors, no explicit deadline. Remove the implicit dependency. Reintroduce as an optional authorized coordinate lookup in v2. |
| health.ping | Constant OK with required dict, no dependency check. Replace with HTTP live and ready probes. |
| REST aliases and agent | No independent working contracts. Remove shim and replace agent with optional evidence synthesis client. No collected passing tests for any old tool. |

## Initial decision before implementation at 2c429c1

Students and research teams need a reproducible way to search curated English and Persian CSV records, inspect provenance and optionally summarize matches from multiple MCP hosts. One deployment serves one trust group. Operators own ingestion. No arbitrary file tools, model-controlled writes or model requirement.

[Latest specification](https://modelcontextprotocol.io/specification/2026-07-28) uses self-contained requests and per-request negotiation. Use SDK [stdio and Streamable HTTP](https://modelcontextprotocol.io/specification/2026-07-28/basic/transports) and structured results. [Authorization](https://modelcontextprotocol.io/specification/2026-07-28/basic/authorization) defines OAuth with audience validation. Static bearer keys are a private client profile only. OAuth-only clients need a compliant gateway. Release check via PyPI JSON on audit date, [mcp 2.4.1](https://pypi.org/project/mcp/2.4.1/) and [FastMCP 4.2.11](https://pypi.org/project/fastmcp/4.2.11/), previously 1.14.1 and 2.12.3. Both support typed tools, templates/resources, prompts, context, lifecycle and clients. [Standalone](https://gofastmcp.com/docs/getting-started/welcome) offers composition and middleware. [Official SDK](https://github.com/modelcontextprotocol/python-sdk) MCPServer and Client already cover this single service, including transport security and OAuth hooks. Use request-scoped connections, no global startup registry or progress tasks. Expose dataset metadata as a URI template. Keep grounding instructions in the optional client since prompt support varies.

Incremental repairs preserve names but require cross-store outbox, reconciliation, queue and contract fixes. Framework-only replacement simplifies dispatch but retains those failure modes. SQLite would ease demos but lose PostgreSQL concurrency and operations. Choose controlled rewrite retaining PostgreSQL, CSV snapshots and MCP. Accept breaking names and reindex cost for transactional generated tsvector + GIN in one database. One bounded record per chunk preserves citations. Exact normalized term retrieval favors entities and identifiers, sacrifices semantic paraphrases and translation. Reconsider hybrid dense ranking only against labeled misses.

~~~text
operator stdin -> validate -> per-dataset transaction -> PostgreSQL rows + search vectors
                                                               ^
host / optional CLI -> stdio or authenticated HTTP -> MCPServer -> scoped queries
optional CLI -> selected evidence only -> local or HTTPS model
~~~

1. P0 lock dependencies, add versioned additive schema in separate DB, reimport trusted snapshots, compare counts/IDs, keep original stores and pin for rollback.
2. P0 validate and atomically replace snapshots, implement scoped ranking and typed native interfaces, restrict HTTP, isolate secrets.
3. P1 exercise SDK clients, failure and concurrency, provider boundary, container startup, CI and demo.
4. Done when both transports discover and call, invalid auth fails closed, no cross-scope rows, interrupted writes preserve old results, replay/update/delete pass, both provider contracts exercised, clean container healthy, benchmark reports hit@1 and p95 (target ≥80% and <100 ms on small local fixture). Require live provider and external ingress validation separately before claiming those integrations. Defer distributed ingestion, public multitenancy and generative evaluation.

## Starting evidence for this revision

At [2c429c1](https://github.com/mobinrt/MCP-server/tree/2c429c19af820cdbb7619bedfec655ba06533f5e), the locked Python 3.12 service passed 26 tests. SDK transports, atomic lexical replacement and a restore worked. `evidence/store.py` required external_id, 8 MiB / 10k rows and replacement only. `evidence/server.py` filtered a static allowlist. The Compose operator was the database owner. The 10-row, 14-query demo scored 12/14 first over SDK HTTP and missed “drugstore” and “art gallery”. An offline E5-base experiment scored 13/14. Citation checking still permitted incorrect content. These small historical experiments motivated the evaluation below. [The pinned report](https://github.com/mobinrt/MCP-server/blob/2c429c19af820cdbb7619bedfec655ba06533f5e/AUDIT.md) retains the full logs summary and old command context.

Screening registry pins from the original lock yielded 282 distinct package/advisory pairs across platform alternatives, including PYSEC-2026-1617 and PYSEC-2026-1364. Exploitability was not assessed. The previous binary database was untracked and retained locally. History still contains it. Back it up outside Git before switching old revisions. Review its sensitivity and any history rewrite separately with the owner.

## Cumulative execution checklist · extension from 2c429c19af820cdbb7619bedfec655ba06533f5e

The preceding sections record the first revision. The following acceptance checks supersede its limits and defaults.

- [x] Pin and audit the original implementation, research SDK and transport options, document architecture and priorities, preserve legacy data and the official SDK.
- [x] Verify fresh install, upgrade, reversible migration, recovery from backups, failure rollback, concurrent writers and least-privilege authorization.
- [x] Exercise the source contract, CSV validation, provenance, stable identity, bounded streaming, atomic patches, deletion and stale-write rejection.
- [x] Evaluate local and API embeddings, lexical, dense and hybrid RRF, Persian and English, abstention, answer correctness, latency and resource usage. Select defaults from measurements.
- [x] Verify typed filters and aggregates, live resource and tool discovery, permissions, updates, removal and standard notifications on connected clients.
- [x] Exercise the actual SDK, independent hosts, stdio and authenticated remote transport, server-side provider configuration and bounded network failures.
- [x] Verify CSV management, status, model selection, answers and evidence through a minimal authenticated English/Persian UI and browser smoke test.
- [x] Scan final images and dependencies, enforce CI gates, document installation, demonstration, backup and operational limitations and prepare only the feature branch for publication. No merge or deployment.

## Current design

**Purpose.** An operator curates structured evidence for one research group. Readers use familiar MCP hosts or the bilingual UI to find a source record, answer a field question or calculate a metric. The operator can independently enable reviewed network tools. No model is trusted to grant access, upload data, pick an endpoint or execute code.

```text
CSV stdin / admin upload → Source.read → normalize + ID + revision → batch encoder
                                                                      ↓
operator / admin → permissions + registry → PostgreSQL 16 + pgvector ← staged COPY
                                             │ RLS, generation check, atomic commit
                                             ├─ NOTIFY → SDK subscription bus → hosts
                                             ↓
browser → same-origin /api ────────→ scoped store ← MCPServer ← stdio / bearer HTTPS
           └→ optional chat adapter      ↑            └→ reviewed time/weather factories
Python host → MCP search → optional chat adapter
```

**Implementation order and reasons**

1. **P0, protect existing data.** Freeze 001 at the exact v1 schema digest. Add [002 and its inverse](evidence/migrations/) under the [migration lock](evidence/migrate.py). Old datasets start private. Use separate non-owner reader and writer logins and row security. Keep administrator privileges for provisioning only. Use backups for lossless rollback. A schema downgrade cannot represent v2 visibility and vectors.
2. **P0, publication.** [Source](evidence/sources.py) returns ordered columns and an iterable of string maps. CSV owns decoding, dialect, quoting and shape. A test-only memory source exercises the same full path without changing core code. [Ingestion](evidence/ingest.py) bounds spooling, normalizes terms, preserves structured fields, records source kind and hashes raw bytes for snapshots. Patches chain the prior revision and operation digest. Batches of 32 enter a temporary table. Acquire a per-name transaction lock and recheck prior state before modifying the current generation. Failed vectors, stale updates or process death before commit leave the previous version intact. Replays avoid duplicate changes. Deletion and replacement update rows and both indexes together. No second database, broker, eventual repair job or file watcher.
3. **P0, query and access.** [Store](evidence/store.py) binds filters as values, maps operators through fixed choices and checks dataset generation in the final query. The reader also encounters PostgreSQL RLS on direct SELECT. The three permanent read-only tools are discovery, bounded search and full filtered aggregation. Use the resource template for metadata. No per-dataset tools and no arbitrary SQL. Numeric metrics report coverage, including excluded nonnumeric values. Text uses normalized case, Persian/Arabic characters and digits, a simple GIN full-text index and OR ranking. Each row is a citable chunk. Dense encoding favors textual values and can truncate long rows. Search uses exact cosine over authorized candidates. This avoids approximate-index losses under filters, with linear scan cost. Top 50 per channel contribute 1/(60 + rank), with exact ID priority and stable ID ties. Explicit lexical queries work during an encoder outage. Never silently mix encoder revisions.
4. **P1, live changes.** [LiveServer](evidence/tools.py) uses the official SDK's lifespan, add/remove methods and subscription bus. Database notifications fire on commit. Published dataset metadata is re-read on list and use. Tool policy is read before discovery and invocation. A lost notification during reconnection requires re-listing but cannot grant access. List-change signals contain no dataset or tool payload. Clients without subscription support must refresh. Reader and privileged roles are checked per request. Weather takes bounded coordinates, has an eight-second deadline and a 32 KiB response bound. The clock validates an IANA zone locally. Only reviewed factories can be enabled. Config changes take effect without restarting. New executable implementations require a reviewed build.
5. **P1, user workflow.** [ASGI routes](evidence/ui.py) share the same store and operator functions. [Static UI](evidence/web/) renders untrusted values as text, handles private/empty/loading/error states and supports RTL. No asset pipeline or browser-side provider keys. Only operators may use server model profiles or mutate state. [The optional client](evidence/client.py) uses real MCP structured results and checks scalar values against the source before rendering. Free-form model prose is withheld. API inference requires data-owner approval.
6. **Acceptance.** [Release check](tests/check.sh) requires fresh startup, real role assertions, migrations, backup recovery, all tests with zero skips, separate host and browser checks, scans and measured quality thresholds. CI does no deployment. PDF, Excel, arbitrary plugins, distributed jobs and public multitenancy fall outside this installation.

## Measurements

Linux x86-64, Python 3.12, PostgreSQL 16.16 and pgvector 1.0.0, local CPU. [Reproducible benchmark](benchmark.py) and [bilingual labels](demo/topics.tsv) use 32 service topics and 160 distractors. The 112 queries contain 32 English and 32 Persian paraphrases (including cross-language pairs), 16 exact IDs, 16 exact names and 16 unsupported topics. Positives each have one gold record. Abstention means zero hits on a negative. Answer accuracy compares both the fee and record ID. It equals hit@1 on this fixture. MRR@5 gives zero beyond five.

| Retrieval | Hit@1 / answer | Recall@5 | MRR@5 | Negative abstention | p50 / p95 ms |
|---|---:|---:|---:|---:|---:|
| Lexical (MiniLM run) | 36.5% | 36.5% | .365 | 100% | 12.6 / 14.0 |
| E5 small dense | 47.9% | 56.3% | .516 | 62.5% | 15.9 / 17.0 |
| E5 small hybrid | 64.6% | 72.9% | .683 | 62.5% | 15.7 / 16.7 |
| MiniLM dense | 64.6% | 65.6% | .651 | 81.3% | 15.6 / 17.8 |
| **MiniLM hybrid** | **80.2%** | **81.3%** | **.807** | **81.3%** | **15.9 / 20.5** |

Choose **MiniLM hybrid** for vectorized datasets in Compose. It improved first hits from 35 to 77 of 96, including 16/16 exact IDs versus 0/16 for dense alone. English paraphrases scored 22/32, Persian 23/32. Dense alone did slightly better on English paraphrases. Three unsupported queries returned false positives. Use lexical mode when exact matches and abstention matter more. [MiniLM](https://huggingface.co/sentence-transformers/paraphrase-multilingual-MiniLM-L12-v2) uses a 128-token cap and 0.45 cosine floor. [E5 small](https://huggingface.co/intfloat/multilingual-e5-small) uses query/passage prefixes, a 256-token cap and 0.82 floor. Both use [pinned quantized exports](fetch_models.py), masked mean pooling and normalization. API embeddings trade local compute for egress, latency and provider drift. Calibrate thresholds afresh for a new model.

Indexing took 1.02 s for MiniLM and 0.97 s for E5. Peak benchmark process RSS including indexing was 617 and 617.4 MiB respectively. Sequential store calls include connections and query encoding, excluding host transport, chat, separate database memory and WAN. This synthetic development set informed tuning. It cannot establish field accuracy on an unseen corpus or predict throughput at the configured maximum. CI requires ≥75% first hits and exact field answers, ≥25 percentage points over lexical, ≥78% recall@5, ≥60% first hits in each paraphrase language, 100% exact IDs, ≥75% abstention, p95 ≤500 ms and peak RSS ≤1,536 MiB.

**Answers.** [Ten cases](demo/answers.py) exercised the HTTP MCP client. Deterministic field extraction got 6/6 supported answers and declined 4/4 unsupported cases. A real CPU SmolLM2-135M-Instruct behind the loopback adapter yielded 5/6 accepted correct answers, one withheld on “cycling”, zero incorrect answers displayed and 4/4 abstentions. Empty retrieval bypasses generation. This measures the pipeline, not the model's independent ability to abstain. A field in an irrelevant row is still a possible error. Model output and CSV cells remain untrusted.

## Verification and remaining exposure

| Local evidence | Result |
|---|---|
| [Service suite](tests/test_service.py) | 32 passed in 9.61 s, zero skips. Includes a 10,001-row file above 8 MiB, malformed and oversized data, alternate source, keyed patch replay, stale writers, interrupted process and failed embeddings. Actual reader cannot see hidden rows or update tables. Writer cannot alter schema. |
| [Recovery](tests/recovery.sh) | Restored the v1 backup, upgraded twice, downgraded and checked original fields, upgraded again, restored a v2 dump into a fresh database and verified lexical and hybrid retrieval plus ten stored embeddings under the reader. |
| [MCP hosts](tests/hosts.cjs) | SDK 2.4.1 negotiated 2026-07-28. Connected stdio and HTTP clients observed dataset add, replace, revoke, publish and archive, and tool add, call, units update, restriction and removal with standard notifications. MCPorter 0.20.1 on Node 24 queried via Docker stdio and a certificate-verified HTTPS loopback proxy with bearer auth. Missing/wrong bearer, hostile Origin and oversized MCP requests failed. Live weather also returned a typed temperature through MCP for Tehran, then was removed. |
| [Browser](tests/ui.cjs) and providers | Headless Chrome exercised login, import, keyed update, search, exact answer, Persian RTL, archive, logout and reader visibility. Trusted loopback TLS fixtures verified console access to allowlisted local and API models, chat and embedding keys, ordering, response parsing and 401 failures. No paid provider account used. |
| Build and scan | Fresh Compose volumes, healthy probes and operator import passed. The Docker registry proxy required preloading the official pgvector image locally. The linux/amd64 config digest matched the pinned manifest. Trivy 0.71.2 found zero **fixable HIGH/CRITICAL** findings in both final images. pip-audit 2.10.1 reported no known runtime advisories and npm audit reported zero for test dependencies. Unfixed issues and optional experimental ML dependencies are outside that gate. Locked dependencies and pinned bases improve repeatability. Signed Debian package upgrades and vulnerability feeds change over time. |

**Deployment boundary.** Static bearer keys are group credentials. A compromised web process with admin uploads enabled has access to writer credentials. Isolate deployments for separate trust groups, restrict admin ingress and rotate secrets. Requests use bounded thread offloading and DB timeouts. Cancellation may leave work running until it reaches a timeout. Monitor CPU, concurrent uploads, dead tuples, disk usage, lock waits and slow-client behavior. Exact vector scans require load tests on the target corpus. Protect database logs, provider logs and backups. No production data was modified. Public OAuth, a specific hosted connector, paid-provider behavior, site capacity, retention and restore objectives require the target infrastructure and credentials. This evidence supports a private pilot only.
