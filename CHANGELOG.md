# Changelog

All notable changes to `vectorhouse-local` will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/), and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [0.1.1] - 2027-01-01

### Changed
- Aligned HTTP wire shapes to **0 `--strict-diff` mismatches** against 5 real read-only Databricks HTTP interactions across 2 scrubbed live cassettes (`tests/fixtures/live/`):
  - `ApiError::Unauthenticated` returns integer `error_code: 401` and `WWW-Authenticate: Bearer realm="DatabricksRealm"`.
  - Added `ApiError::EndpointNotFound` returning `404` with `error_code: "NOT_FOUND"` for missing Vector Search endpoints (preserving `RESOURCE_DOES_NOT_EXIST` for indexes and serving endpoints).
  - Added Google RPC `details` (`@type: "type.googleapis.com/google.rpc.RequestInfo"`) to `DatabricksErrorBody`.
  - Enriched `ServingEndpointInfo` with `capabilities`, `config.served_entities[].foundation_model`, and `permission_level: "CAN_MANAGE"`.
  - Updated `vectorhouse-vcr::compare_json_shape` to enforce exact equality on both string and integer `error_code` values.
- Added in-process E2E strict-diff VCR conformance test (`replays_committed_vcr_fixtures_with_zero_strict_diffs`) covering all 9 contract and live interactions.
- Added live daemon E2E smoke test to `.github/workflows/ci.yml` (Python quickstart, `--strict-diff` VCR replay against `contract` & `live`, graceful `SIGTERM` exit, and `init --tls`).
- Updated Web Console, Product Site, Interactive Demo, `README.md`, `COMPATIBILITY.md`, and `ROADMAP.md` for `v0.1.1`.

## [0.1.0] - 2026-12-29

### Added
- Five-crate Rust workspace (`vectorhouse-index`, `vectorhouse-gateway`, `vectorhouse-vcr`, `vectorhouse-api`, `vectorhoused`) targeting MSRV `1.95.0` under MIT license.
- `vectorhouse-index`:
  - Deterministic pure-Rust HNSW graph index + exact scan backend with cosine, dot-product, and L2 metrics.
  - Filtered-search fallback guaranteeing deterministic recall under selective metadata filters and soft-deleted tombstones.
  - SQL-like `filter_string` and Databricks `filters_json` parser/evaluator (`=`, `!=`, `<>`, `<`, `<=`, `>`, `>=`, `IN`, `NOT IN`, `LIKE`, `IS NULL`, `IS NOT NULL`, `AND`/`OR`/`NOT`, parentheses) with `proptest` fuzzing.
  - Pure-Rust BM25 inverted index and Reciprocal Rank Fusion (RRF) scorer for `HYBRID` search.
  - Atomic write-sync-rename disk persistence and real Delta-Sync reader/watermark tracker powered by `delta-rs` v1.1 with incremental append and Change Data Feed (`_change_data` `cdc` actions: `insert`, `update_postimage`, `delete`) support.
  - Sparse query vector scoring (`query_vector_sparse`) and deterministic cross-column reranker (`columns_to_rerank`).
- `vectorhouse-gateway`:
  - Mosaic AI Gateway `/serving-endpoints` and `/serving-endpoints/{name}/invocations` handler (with `/api/2.0` aliases).
  - Deterministic, unit-norm SHA-256 signed random-projection offline embeddings (unigrams, bigrams, character trigrams).
  - Deterministic offline mock chat completions matching OpenAI / Mosaic AI Gateway response shapes.
  - Optional opt-in Ollama HTTP pass-through client (disabled by default).
  - Per-endpoint token-bucket rate limiter and bounded secret-scrubbed payload audit log.
- `vectorhouse-api`:
  - Local OAuth 2.0 `POST /oidc/v1/token` JWT issuer (ephemeral CSPRNG signing key) and Unity Catalog RBAC enforcement returning Databricks `401 UNAUTHENTICATED` / `403 PERMISSION_DENIED` JSON envelopes.
  - Full Vector Search endpoints CRUD, indexes CRUD (`DIRECT_ACCESS` and `DELTA_SYNC`), `query` (`ANN`/`HYBRID`, `query_vector_sparse`, `columns_to_rerank`), `upsert-data`, `delete-data`, and incremental `sync`.
  - Embedded Web Console UI (`GET /`) with Live Fault Injector, admin audit endpoint (`GET /api/2.0/vectorhouse/audit`), runtime fault injection (`GET/POST /api/2.0/vectorhouse/fault`), native TLS/mTLS listener (`[tls]`), and `VectorhouseTestServer` test harness.
  - Observability endpoints: `GET /healthz`, `GET /readyz`, `GET /metrics` (Prometheus text exposition).
- `vectorhouse-vcr`:
  - Secret-scrubbing HTTP VCR recorder, mandatory post-scrub leak scanner, and `--strict-diff` conformance replayer with `proptest` idempotency tests.
- `vectorhoused`:
  - CLI subcommands: `serve` (with `--tls`), `init` (with `--tls`), `sync`, `query`, `vcr-capture`, `vcr-replay` with documented exit codes `0`/`1`/`2`/`3`, graceful shutdown, and `[package.metadata.binstall]`.
- Distribution, site & CI:
  - Product site (`site/index.html`) + interactive browser demo (`site/demo.html`), Docker Compose, Python quickstart, custom dark-mode visuals, Ubuntu CI (`fmt`, `clippy -D warnings`, `test`, `doc -D warnings`, `msrv 1.95.0`, `cargo-deny`, VCR leak scan), GitHub Pages deploy, advisory macOS CI, and Linux/macOS release workflows.
