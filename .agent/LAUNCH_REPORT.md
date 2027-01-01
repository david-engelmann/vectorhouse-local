# Launch Report — vectorhouse-local `0.1.0`

- **Date:** 2027-01-01
- **Repository:** `https://github.com/david-engelmann/vectorhouse-local`
- **Product Site:** `https://david-engelmann.github.io/vectorhouse-local/`
- **Interactive Demo:** `https://david-engelmann.github.io/vectorhouse-local/demo.html`

## Delivered Crates (`0.1.0`, MSRV `1.95.0`, MIT)
- `vectorhouse-index`: Deterministic pure-Rust HNSW + exact ANN index (`cosine`, `dot_product`, `l2`), filtered-recall fallback, SQL-like `filter_string` + Databricks `filters_json` parser/evaluator, BM25 + RRF hybrid search, `query_vector_sparse`, deterministic `columns_to_rerank`, atomic disk snapshots, and real `delta-rs` v1.1 Delta-Sync reader/watermark tracker with `INCREMENTAL_CDF`, `INCREMENTAL_APPEND`, and `FULL_REFRESH` fallback.
- `vectorhouse-gateway`: Mosaic AI Gateway `/serving-endpoints` and `/serving-endpoints/{name}/invocations` handler (plus `/api/2.0` aliases), deterministic unit-norm SHA-256 signed projection offline embeddings, mock chat completions, opt-in Ollama pass-through, token-bucket rate limiting, and bounded secret-scrubbed payload audit log.
- `vectorhouse-api`: Wire-compatible Axum REST API with local `POST /oidc/v1/token` OAuth 2.0 JWT issuer (ephemeral CSPRNG key), Unity Catalog RBAC (`401`/`403` Databricks error envelopes), Vector Search endpoints/indexes CRUD, `query`, `upsert-data`, `delete-data`, incremental `sync`, embedded Web Console UI (`GET /`) with Live Fault Injector, admin audit API (`GET /api/2.0/vectorhouse/audit`), runtime fault injection (`GET/POST /api/2.0/vectorhouse/fault`), native TLS/mTLS listener (`rustls` + `rustls-pki-types` + `rcgen`), `/healthz`, `/readyz`, `/metrics`, and `VectorhouseTestServer` / `VectorhouseTestServerBuilder`.
- `vectorhouse-vcr`: Token-scrubbing HTTP VCR recorder, mandatory post-scrub leak scanner, and `--strict-diff` conformance replayer.
- `vectorhoused`: Daemon CLI (`serve --tls`, `init --tls`, `sync`, `query`, `vcr-capture`, `vcr-replay`) with exit codes `0`/`1`/`2`/`3`, graceful shutdown, and `[package.metadata.binstall]`.

## Verification Summary
- `actionlint`: passed (0 issues across all 5 workflows)
- `cargo fmt --all -- --check`: passed
- `cargo clippy --workspace --all-targets --offline -- -D warnings`: passed (0 warnings)
- `cargo test --workspace --offline`: **30/30 passed**
  - `vectorhouse-api`: 4 passed (RBAC, fault controller, TLS/mTLS self-signed acceptor, `proptest` JSON decoder)
  - `vectorhouse-gateway`: 4 passed (embeddings, chat/rate limit, audit scrubbing, burst limit)
  - `vectorhouse-index`: 16 passed (metrics, BM25, RRF, HNSW, sparse vectors + reranker, filters + `proptest`, persistence, real `delta-rs` incremental append + CDF `cdc` actions)
  - `vectorhouse-vcr`: 4 passed (planted secret-safety, `proptest` idempotency, strict-diff, leak rejection)
  - `vectorhoused` (`tests/e2e.rs`): 2 passed (full RAG lifecycle, `INCREMENTAL_APPEND`, `columns_to_rerank` + `query_vector_sparse`, fault injection `403`/`429`/`503`, Web Console, audit RBAC, restart persistence, `VectorhouseTestServer`)
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline`: passed
- `cargo deny check`: `advisories ok, bans ok, licenses ok, sources ok` (replaced `rustls-pemfile` with `rustls-pki-types::pem::PemObject`)
- `cargo package --workspace --allow-dirty --offline --no-verify`: all 5 crates packaged cleanly
- VCR audit (`tests/fixtures/live` & `tests/fixtures/contract`): clean (0 leaks)

## Secret Safety
- Zero tokens, JWTs, AWS keys, signed URLs, emails, or real workspace hostnames appear in committed fixtures, docs, site files, or this report.
