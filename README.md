# vectorhouse-local (`vectorhoused`)

**MinIO for Databricks Vector Search & Mosaic AI Gateway** — local Delta-Sync vector indexes, fast pure-Rust HNSW + hybrid BM25/RRF search, deterministic offline embeddings (plus optional Ollama pass-through), and token-scrubbing VCR conformance for local dev and zero-credential CI.

> Not affiliated with or endorsed by Databricks.

## Why vectorhouse-local?
Point your RAG pipelines, `databricks-vectorsearch` / Databricks SDK clients, and CI suites at `http://127.0.0.1:8084` with zero cloud accounts, zero running vector-search endpoints, and zero leaked secrets:
- **Real Delta-Sync via `delta-rs` v1.1** — `POST .../sync` reads committed Parquet snapshots and tracks Delta table watermarks (`NO_OP` when version is unchanged, atomic refresh on new commits).
- **Fast pure-Rust ANN + Hybrid Search** — Deterministic HNSW graph + exact scan (`cosine`, `dot_product`, `l2`), SQL-like `filter_string` + Databricks `filters_json` evaluators, BM25 inverted index, and Reciprocal Rank Fusion (RRF).
- **Local Mosaic AI Gateway** — `/serving-endpoints/{name}/invocations` serving deterministic unit-norm offline embeddings, mock chat completions, optional Ollama pass-through, per-endpoint rate limiting, and secret-scrubbed payload audit logs.
- **Production-style security & operations** — Local `/oidc/v1/token` OAuth 2.0 JWT issuance (ephemeral CSPRNG signing key), Unity Catalog RBAC (`401`/`403` Databricks error envelopes), atomic disk persistence, Prometheus `/metrics`, bounded channels, and graceful shutdown.
- **VCR secret safety** — `vectorhouse-vcr` scrubs tokens, JWTs, AWS keys, signed URLs, emails, and Databricks workspace hosts before saving cassettes and fails CI on any leak or `--strict-diff` mismatch.

## Quickstart

```bash
# 1. Generate a local config (synthetic local credentials only)
cargo run --bin vectorhoused -- init --out vectorhouse.toml

# 2. Start the daemon (default bind 127.0.0.1:8084)
cargo run --bin vectorhoused -- serve --config vectorhouse.toml

# 3. Mint a local OAuth bearer token (default synthetic admin principal)
TOKEN=$(curl -s -X POST http://127.0.0.1:8084/oidc/v1/token \
  -d grant_type=client_credentials \
  -d client_id=local-admin \
  -d client_secret=local-dev-admin | jq -r .access_token)

# 4. Create a Vector Search endpoint and DIRECT_ACCESS index
curl -s -X POST http://127.0.0.1:8084/api/2.0/vector-search/endpoints \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"name":"rag-ep","endpoint_type":"STANDARD"}'

curl -s -X POST http://127.0.0.1:8084/api/2.0/vector-search/indexes \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{
    "name": "main.rag.docs",
    "endpoint_name": "rag-ep",
    "primary_key": "id",
    "index_type": "DIRECT_ACCESS",
    "direct_access_index_spec": {
      "embedding_source_columns": [{
        "name": "text",
        "embedding_model_endpoint_name": "vectorhouse-embed-128"
      }]
    }
  }'

# 5. Upsert rows (auto-embedded offline) and run a HYBRID filtered query
curl -s -X POST http://127.0.0.1:8084/api/2.0/vector-search/indexes/main.rag.docs/upsert-data \
  -H "Authorization: Bearer $TOKEN" -H "Content-Type: application/json" \
  -d '{"inputs_json":"[{\"id\":\"1\",\"text\":\"delta lake acid sync\",\"category\":\"storage\"}]"}'

export VECTORHOUSE_TOKEN="$TOKEN"
cargo run --bin vectorhoused -- query \
  --index main.rag.docs \
  --text "delta acid" \
  --hybrid \
  --filter "category = 'storage'"
```

## CLI Subcommands

| Command | Description |
| --- | --- |
| `vectorhoused serve [--config vectorhouse.toml] [--bind 127.0.0.1:8084] [--data-dir ...] [--dev-open]` | Run the HTTP daemon with graceful shutdown. |
| `vectorhoused init [--out vectorhouse.toml] [--force]` | Write a sample config containing only synthetic local dev principals. |
| `vectorhoused sync --index <full_name> [--config ...] [--url ...] [--force]` | Trigger a `delta-rs` Delta-Sync refresh against local storage or a running daemon. |
| `vectorhoused query --index <full_name> --text "..." [--num-results 5] [--hybrid] [--filter "..."]` | Query a vector index over HTTP. |
| `vectorhoused vcr-capture --out tests/fixtures/live [--endpoint ...] [--token-env DATABRICKS_TOKEN]` | Capture scrubbed read-only HTTP fixtures (fails on leak detection). |
| `vectorhoused vcr-replay --fixtures tests/fixtures/live [--strict-diff] [--target ...]` | Audit cassettes for secret leaks and optionally verify strict schema conformance. |

**Exit codes:** `0` success · `1` runtime/config/storage error · `2` invalid CLI usage · `3` VCR leak-audit or strict-diff failure.

## Workspace Layout
- `crates/vectorhouse-index` — HNSW / exact ANN index, metadata filter engine, BM25 + RRF hybrid search, atomic persistence, and `delta-rs` Delta-Sync reader.
- `crates/vectorhouse-gateway` — Mosaic AI Gateway serving endpoints, deterministic offline embeddings, mock chat completions, optional Ollama client, rate limiting, and scrubbed payload audit log.
- `crates/vectorhouse-api` — Axum REST router, local OAuth 2.0 `/oidc/v1/token`, Unity Catalog RBAC, Prometheus `/metrics`, and state coordination.
- `crates/vectorhouse-vcr` — Secret-scrubbing HTTP VCR recorder, leak scanner, and `--strict-diff` conformance replayer.
- `crates/vectorhoused` — Main CLI daemon binary and offline end-to-end tests.

## Documentation
- [SPEC.md](SPEC.md) — Endpoint surface, CLI contract, and exit codes
- [COMPATIBILITY.md](COMPATIBILITY.md) — Detailed API parity matrix and known differences
- [CONTRIBUTING.md](CONTRIBUTING.md) — Local test suite and contribution standards
- [SECURITY.md](SECURITY.md) — Secret-safety policy and vulnerability reporting
- [CHANGELOG.md](CHANGELOG.md) — Release notes

## Optional Ollama Pass-Through
Offline deterministic embeddings and mock chat completions are enabled by default. To route a serving endpoint to a local Ollama daemon, set `ollama_url = "http://127.0.0.1:11434"` under `[gateway]` and `ollama_model = "nomic-embed-text"` (or a chat model) on the endpoint entry in `vectorhouse.toml`.

## Part of [localhouse.dev](https://localhouse.dev)
- [`zerobus-local`](https://zerobus.localhouse.dev) · [`pipesql-rs`](https://pipesql.localhouse.dev) · [`opensharing-rs`](https://opensharing.localhouse.dev) · [`icegauge`](https://icegauge.localhouse.dev) · [`lakewatch-local`](https://lakewatch.localhouse.dev)
- Next lanes: `localhouse-cli`, `vectorhouse-local`, `sqlhouse-local`, `lakeflow-local`

## License
MIT — see [LICENSE](LICENSE).
