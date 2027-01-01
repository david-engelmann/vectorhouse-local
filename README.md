<p align="center">
  <img src="https://raw.githubusercontent.com/david-engelmann/vectorhouse-local/main/docs/images/hero-banner.png" alt="vectorhouse-local (vectorhoused) — MinIO for Databricks Vector Search & Mosaic AI Gateway" width="100%" />
</p>

<p align="center">
  <a href="https://github.com/david-engelmann/vectorhouse-local/actions/workflows/ci.yml"><img src="https://img.shields.io/github/actions/workflow/status/david-engelmann/vectorhouse-local/ci.yml?branch=main&style=flat-square&label=CI" alt="CI" /></a>
  <a href="https://crates.io/crates/vectorhoused"><img src="https://img.shields.io/crates/v/vectorhoused?style=flat-square&color=f97316" alt="crates.io" /></a>
  <a href="https://docs.rs/vectorhouse-api"><img src="https://img.shields.io/docsrs/vectorhouse-api?style=flat-square&label=docs.rs" alt="docs.rs" /></a>
  <a href="https://github.com/david-engelmann/vectorhouse-local/blob/main/LICENSE"><img src="https://img.shields.io/badge/license-MIT-3b82f6?style=flat-square" alt="License: MIT" /></a>
  <img src="https://img.shields.io/badge/MSRV-1.95.0-f97316?style=flat-square" alt="MSRV 1.95.0" />
  <a href="https://github.com/david-engelmann/vectorhouse-local/pkgs/container/vectorhouse-local"><img src="https://img.shields.io/badge/GHCR-linux%2Famd64-10b981?style=flat-square" alt="GHCR Container" /></a>
  <a href="https://david-engelmann.github.io/vectorhouse-local/demo.html"><img src="https://img.shields.io/badge/Interactive%20Demo-Live-f97316?style=flat-square" alt="Interactive Browser Demo" /></a>
  <a href="https://david-engelmann.github.io/vectorhouse-local/"><img src="https://img.shields.io/badge/Product%20Site-GitHub%20Pages-10b981?style=flat-square" alt="Product Site" /></a>
</p>

<p align="center">
  <a href="https://david-engelmann.github.io/vectorhouse-local/"><strong>Product Site</strong></a> &middot;
  <a href="https://david-engelmann.github.io/vectorhouse-local/demo.html"><strong>Interactive Demo</strong></a> &middot;
  <a href="#quickstart">Quickstart</a> &middot;
  <a href="#drop-in-for-databricks-clients">Drop-In Clients</a> &middot;
  <a href="#embedded-web-console">Web Console</a> &middot;
  <a href="#architecture">Architecture</a> &middot;
  <a href="https://localhouse.dev"><strong>localhouse.dev</strong></a> &middot;
  <a href="COMPATIBILITY.md">Compatibility</a> &middot;
  <a href="ROADMAP.md">Roadmap</a>
</p>

**MinIO for Databricks Vector Search & Mosaic AI Gateway** — local Delta-Sync vector indexes, fast pure-Rust HNSW + hybrid BM25/RRF search, deterministic offline embeddings (plus optional Ollama pass-through), and token-scrubbing VCR conformance for local dev and zero-credential CI.

> Not affiliated with or endorsed by Databricks.

---

## Why `vectorhouse-local`?

| | |
|---|---|
| **Real Delta-Sync & CDF via `delta-rs` v1.1** | `POST .../sync` reads real Delta `_delta_log` commits incrementally via `_change_data` (CDF `insert`/`update_postimage`/`delete`) or append-only `add` files, skips unchanged versions (`NO_OP`), and falls back cleanly to full refresh on non-CDF overwrites. |
| **Pure-Rust HNSW + Hybrid RRF + Reranker** | Deterministic HNSW graph + exact scan (`cosine`, `dot_product`, `l2`), filtered-recall fallback, SQL-like `filter_string` + Databricks `filters_json` evaluators, BM25 + RRF, `query_vector_sparse`, and deterministic `columns_to_rerank`. |
| **Local Mosaic AI Gateway** | `/serving-endpoints/{name}/invocations` serving deterministic unit-norm offline embeddings, mock chat completions, opt-in Ollama pass-through, token-bucket rate limiting (`429`), and secret-scrubbed payload audit logs. |
| **Security, TLS/mTLS & Fault Injection** | Local `/oidc/v1/token` OAuth 2.0 JWTs (ephemeral CSPRNG key), UC RBAC (`401`/`403`), native TLS/mTLS (`--tls` / `[tls]`), live fault injection (`/api/2.0/vectorhouse/fault`), embedded Web Console (`/`), and Prometheus `/metrics`. |
| **VCR Secret Safety** | `vectorhouse-vcr` scrubs tokens, JWTs, AWS keys, signed URLs, emails, and Databricks workspace hosts before saving cassettes and verifies **0 `--strict-diff` mismatches** against both synthetic contract and scrubbed live Databricks read-only cassettes in CI. |

---

## Drop-In for Databricks Clients

Point your Vector Search client at `http://127.0.0.1:8084` — your indexing, filtering, and query code stays unchanged:

```diff
- client = VectorSearchClient(workspace_url="https://<your-workspace>", personal_access_token=...)
+ client = VectorSearchClient(workspace_url="http://127.0.0.1:8084", personal_access_token=local_oauth_jwt)
```

<details>
<summary><strong>Python Quickstart (zero dependencies, <code>examples/python_sdk_quickstart.py</code>)</strong></summary>

```bash
python3 examples/python_sdk_quickstart.py
```

Demonstrates OAuth token minting, endpoint creation, `DIRECT_ACCESS` index creation, auto-embedded upsert, `ANN` + `filter_string`, `HYBRID` + `filters_json`, and Mosaic AI Gateway embeddings + mock chat completions (with an included snippet for `databricks-vectorsearch`).

</details>

<details>
<summary><strong>Embeddable In-Process Rust Test Harness (<code>VectorhouseTestServer</code>)</strong></summary>

```rust
use vectorhouse_api::VectorhouseTestServer;

#[tokio::test]
async fn offline_rag_lifecycle() {
    let srv = VectorhouseTestServer::builder()
        .with_delta_table("main.rag.source_docs", "./path/to/delta")
        .start()
        .await
        .expect("start vectorhouse test server");
    let token = srv.mint_token("local-admin").expect("mint token");
    let url = srv.http_url().expect("http url");
    // Send Vector Search & AI Gateway calls to `url` with Bearer `token`.
    srv.shutdown().await.expect("shutdown");
}
```

Use `.build_in_process()` with `tower::ServiceExt::oneshot` for ultra-fast tests inside network-disabled sandboxes.

</details>

---

## Quickstart

```bash
# Install from crates.io (or prebuilt binary via cargo-binstall)
cargo install vectorhoused
# cargo binstall vectorhoused

# 1. Generate a local config (add --tls to generate localhost self-signed cert/key)
vectorhoused init --out vectorhouse.toml

# 2. Start the daemon (default bind 127.0.0.1:8084; add --tls for HTTPS)
vectorhoused serve --config vectorhouse.toml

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

### Docker Compose

```bash
docker compose up --build
# Daemon + Web Console ready at http://127.0.0.1:8084/
```

---

## Embedded Web Console

Open **`http://127.0.0.1:8084/`** while `vectorhoused serve` is running to inspect live Prometheus KPIs, mint `local-admin` / `local-reader` OAuth JWTs, test `401`/`403` RBAC responses, create indexes, run `ANN` vs. `HYBRID` queries with `debug_level=1`, invoke Mosaic AI Gateway endpoints, and inspect the scrubbed audit log (`GET /api/2.0/vectorhouse/audit`, admin only).

No local binary yet? Try the **[client-side interactive browser simulator](https://david-engelmann.github.io/vectorhouse-local/demo.html)**.

---

## Architecture

<p align="center">
  <img src="docs/images/architecture.png" alt="vectorhouse-local architecture diagram" width="100%" />
</p>

### Workspace Layout
- `crates/vectorhouse-index` — HNSW / exact ANN index, metadata filter engine, BM25 + RRF hybrid search, atomic persistence, and `delta-rs` Delta-Sync reader.
- `crates/vectorhouse-gateway` — Mosaic AI Gateway serving endpoints, deterministic offline embeddings, mock chat completions, optional Ollama client, rate limiting, and scrubbed payload audit log.
- `crates/vectorhouse-api` — Axum REST router, embedded Web Console (`/`), local OAuth 2.0 `/oidc/v1/token`, Unity Catalog RBAC, Prometheus `/metrics`, admin audit endpoint, and `VectorhouseTestServer`.
- `crates/vectorhouse-vcr` — Secret-scrubbing HTTP VCR recorder, leak scanner, and `--strict-diff` conformance replayer.
- `crates/vectorhoused` — Main CLI daemon binary and offline end-to-end tests.

---

## CLI Subcommands

| Command | Description |
| --- | --- |
| `vectorhoused serve [--config vectorhouse.toml] [--bind 127.0.0.1:8084] [--data-dir ...] [--tls] [--dev-open]` | Run the HTTP/HTTPS daemon and Web Console with graceful shutdown. |
| `vectorhoused init [--out vectorhouse.toml] [--tls] [--force]` | Write a sample config (and optional self-signed localhost TLS cert/key). |
| `vectorhoused sync --index <full_name> [--config ...] [--url ...] [--force]` | Trigger a `delta-rs` Delta-Sync refresh against local storage or a running daemon. |
| `vectorhoused query --index <full_name> --text "..." [--num-results 5] [--hybrid] [--filter "..."]` | Query a vector index over HTTP. |
| `vectorhoused vcr-capture --out tests/fixtures/live [--endpoint ...] [--token-env DATABRICKS_TOKEN]` | Capture scrubbed read-only HTTP fixtures (fails on leak detection). |
| `vectorhoused vcr-replay --fixtures tests/fixtures/live [--strict-diff] [--target ...]` | Audit cassettes for secret leaks and optionally verify strict schema conformance. |

**Exit codes:** `0` success · `1` runtime/config/storage error · `2` invalid CLI usage · `3` VCR leak-audit or strict-diff failure.

## Optional Ollama Pass-Through
Offline deterministic embeddings and mock chat completions are enabled by default. To route a serving endpoint to a local Ollama daemon, set `ollama_url = "http://127.0.0.1:11434"` under `[gateway]` and `ollama_model = "nomic-embed-text"` (or a chat model) on the endpoint entry in `vectorhouse.toml`. See [examples/vectorhouse.toml](examples/vectorhouse.toml).

## Documentation
- [SPEC.md](SPEC.md) — Endpoint surface, CLI contract, and exit codes
- [COMPATIBILITY.md](COMPATIBILITY.md) — Detailed API parity matrix and known differences
- [ROADMAP.md](ROADMAP.md) — Planned milestones (`v0.2.0` → `v1.0.0`)
- [CONTRIBUTING.md](CONTRIBUTING.md) — Local test suite and contribution standards
- [CODE_OF_CONDUCT.md](CODE_OF_CONDUCT.md) — Community standards
- [SECURITY.md](SECURITY.md) — Secret-safety policy and vulnerability reporting
- [CHANGELOG.md](CHANGELOG.md) — Release notes

## Part of [localhouse.dev](https://localhouse.dev)
- [`zerobus-local`](https://zerobus.localhouse.dev) · [`pipesql-rs`](https://pipesql.localhouse.dev) · [`opensharing-rs`](https://opensharing.localhouse.dev) · [`icegauge`](https://icegauge.localhouse.dev) · [`lakewatch-local`](https://lakewatch.localhouse.dev) · [`vectorhouse-local`](https://david-engelmann.github.io/vectorhouse-local/)
- Next lanes: `localhouse-cli`, `sqlhouse-local`, `lakeflow-local`

## License
MIT — see [LICENSE](LICENSE).
