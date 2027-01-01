# Compatibility Matrix — vectorhouse-local `0.1.1`

`vectorhouse-local` targets wire compatibility with the Databricks Vector Search REST API, Mosaic AI Gateway serving-endpoints API, and OAuth 2.0 `client_credentials` token flow for **offline local development and CI**.

> Not affiliated with or endorsed by Databricks.

## Live Workspace Conformance Verification
Verified with **0 `--strict-diff` mismatches** against 5 real read-only Databricks HTTP interactions across 2 scrubbed cassettes in [`tests/fixtures/live/`](tests/fixtures/live/README.md) (plus 4 synthetic contract interactions in `tests/fixtures/contract/`), enforced in CI on every push and PR. Zero Vector Search or serving endpoints were created during live capture.

Parity alignments verified from live capture in `0.1.1`:
- Unauthenticated `401` responses return integer `error_code: 401` and `WWW-Authenticate: Bearer realm="DatabricksRealm"`.
- Missing Vector Search endpoints (`GET/DELETE /api/2.0/vector-search/endpoints/{name}`, or missing target endpoint on index create) return `404` with `error_code: "NOT_FOUND"`.
- Missing Vector Search indexes and serving endpoints return `404` with `error_code: "RESOURCE_DOES_NOT_EXIST"`.
- Error JSON envelopes include Google RPC `details` (`@type: "type.googleapis.com/google.rpc.RequestInfo"`).
- Serving endpoint metadata includes `capabilities`, `config.served_entities[].foundation_model`, and `permission_level: "CAN_MANAGE"`.

## REST API Surface

| Endpoint | Status | Notes |
| --- | --- | --- |
| `POST /oidc/v1/token` | Implemented | Supports `grant_type=client_credentials` via HTTP Basic auth, form encoding, or JSON; issues ephemeral CSPRNG HS256 JWTs. |
| `GET /api/2.0/vector-search/endpoints` | Implemented | Returns `{ "endpoints": [...] }`. Requires `USE_ENDPOINT` privilege. |
| `POST /api/2.0/vector-search/endpoints` | Implemented | Accepts `STANDARD` / `STORAGE_OPTIMIZED`; returns `ONLINE` status immediately. Requires `MANAGE`. |
| `GET /api/2.0/vector-search/endpoints/{name}` | Implemented | Returns endpoint metadata or `404 NOT_FOUND` (with RPC `details`). |
| `DELETE /api/2.0/vector-search/endpoints/{name}` | Implemented | Rejects deletion while indexes remain attached (`400 INVALID_PARAMETER_VALUE`). |
| `GET /api/2.0/vector-search/indexes` | Implemented | Optional `?endpoint_name=` filter; returns `{ "vector_indexes": [...] }`. |
| `POST /api/2.0/vector-search/indexes` | Implemented | Supports `DIRECT_ACCESS` and `DELTA_SYNC`. Validates `schema_json` and attached endpoint existence. |
| `GET /api/2.0/vector-search/indexes/{index_name}` | Implemented | Returns index metadata, status, `indexed_row_count`, and `last_sync_watermark` (local extension). |
| `DELETE /api/2.0/vector-search/indexes/{index_name}` | Implemented | Deletes metadata and on-disk index snapshot. |
| `POST /api/2.0/vector-search/indexes/{index_name}/query` | Implemented | Supports `query_text`, `query_vector`, `query_vector_sparse`, `columns_to_rerank`, `query_type` (`ANN` \| `HYBRID`), `num_results`, `columns`, `filters_json`, `filter_string`, `score_threshold`, `debug_level` (includes `rerank_time`). |
| `POST /api/2.0/vector-search/indexes/{index_name}/upsert-data` | Implemented | Accepts Databricks `inputs_json` stringified row array on `DIRECT_ACCESS` indexes; auto-embeds missing vector columns via the configured serving endpoint. Rejected with `400` on `DELTA_SYNC`. |
| `POST /api/2.0/vector-search/indexes/{index_name}/delete-data` | Implemented | Deletes by `primary_keys` on `DIRECT_ACCESS` indexes. Rejected with `400` on `DELTA_SYNC`. |
| `POST /api/2.0/vector-search/indexes/{index_name}/sync` | Implemented | Reads real Delta tables via `delta-rs` v1.1 with `INCREMENTAL_CDF` (`_change_data` `cdc` actions), `INCREMENTAL_APPEND` (add-only commits), `NO_OP` watermark skip, and automatic `FULL_REFRESH` fallback on non-CDF overwrites or `?force=true`. |
| `GET /api/2.0/vectorhouse/audit` | Implemented | Admin-only scrubbed Mosaic AI Gateway audit log snapshot. |
| `GET/POST /api/2.0/vectorhouse/fault` | Implemented | Admin-only live runtime fault injection (`none`, `latency`, `rate_limit`, `unavailable`, `error_rate`). |
| `GET /serving-endpoints` (+ `/api/2.0/...`) | Implemented | Lists configured embedding and chat endpoints (`READY`). |
| `GET /serving-endpoints/{name}` (+ `/api/2.0/...`) | Implemented | Single endpoint metadata or `404`. |
| `POST /serving-endpoints/{name}/invocations` (+ `/api/2.0/...`) | Implemented | Deterministic offline unit-norm embeddings & mock chat completions, optional opt-in Ollama pass-through, token-bucket rate limiting (`429 REQUEST_LIMIT_EXCEEDED`), and scrubbed payload audit log. |
| `GET /healthz`, `GET /readyz`, `GET /metrics` | Implemented | Unauthenticated liveness, readiness (`503` while draining), and Prometheus text metrics. |

## Behavioral Differences vs. Cloud Databricks
- **Instant provisioning & sync:** Endpoints and indexes report `ONLINE` / `READY` immediately; `CONTINUOUS` Delta-Sync pipelines execute on-demand via `POST .../sync` or `vectorhoused sync`.
- **Deterministic offline embeddings:** Default embedding endpoints (`vectorhouse-embed-128`, `databricks-bge-large-en`, `databricks-gte-large-en`) use SHA-256 signed feature hashing (unigrams, bigrams, character trigrams) rather than neural weights. Configure `gateway.ollama_url` for local neural embeddings/chat via Ollama.
- **Filtered HNSW recall fallback:** If selective metadata filters or tombstones prevent the HNSW traversal from returning `k` matching rows, `vectorhouse-index` falls back to an exact filtered scan so local RAG tests remain deterministic.
- **Error envelope extensions:** `4xx`/`5xx` JSON responses include `error_code` (`401` integer for unauthenticated, string otherwise), `message`, Google RPC `details` (`RequestInfo`), plus `error_id` and `request_id` (also returned in `x-request-id`).
- **Out of scope for `0.1.1`:** Distributed sharded ANN clusters, in-process GPU embedding inference, SIMD distance kernels, memory-mapped HNSW graphs, and cloud Unity Catalog lineage.
