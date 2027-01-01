# Launch Report — vectorhouse-local `0.1.1`

- **Date:** 2027-01-01
- **Repository:** `https://github.com/david-engelmann/vectorhouse-local`
- **Product Site:** `https://david-engelmann.github.io/vectorhouse-local/`
- **Interactive Demo:** `https://david-engelmann.github.io/vectorhouse-local/demo.html`
- **Container Image:** `ghcr.io/david-engelmann/vectorhouse-local` (`Public`, linked to repository)
- **Previous Release (`v0.1.0`):** Published on crates.io (all 5 crates, HTTP 200), GHCR `:v0.1.0`/`:latest`, and GitHub Release with all 3 binaries (`x86_64-unknown-linux-gnu`, `aarch64-apple-darwin`, `x86_64-apple-darwin`).

## Delivered Crates (`0.1.1`, MSRV `1.95.0`, MIT)
- `vectorhouse-index`: Deterministic pure-Rust HNSW + exact ANN index (`cosine`, `dot_product`, `l2`), filtered-recall fallback, SQL-like `filter_string` + Databricks `filters_json` parser/evaluator, BM25 + RRF hybrid search, `query_vector_sparse`, deterministic `columns_to_rerank`, atomic disk snapshots, and real `delta-rs` v1.1 Delta-Sync reader/watermark tracker with `INCREMENTAL_CDF`, `INCREMENTAL_APPEND`, and `FULL_REFRESH` fallback.
- `vectorhouse-gateway`: Mosaic AI Gateway `/serving-endpoints` and `/serving-endpoints/{name}/invocations` handler (plus `/api/2.0` aliases), full live `capabilities` / `config.served_entities[].foundation_model` / `permission_level` metadata, deterministic unit-norm SHA-256 signed projection offline embeddings, mock chat completions, opt-in Ollama pass-through, token-bucket rate limiting, and bounded secret-scrubbed payload audit log.
- `vectorhouse-api`: Wire-compatible Axum REST API aligned to **0 `--strict-diff` mismatches** against live read-only Databricks cassettes (`error_code: 401` integer + `WWW-Authenticate: Bearer realm="DatabricksRealm"`, `404 NOT_FOUND` for missing VS endpoints, `404 RESOURCE_DOES_NOT_EXIST` for missing indexes/serving endpoints, Google RPC `RequestInfo` `details`), local `POST /oidc/v1/token`, Unity Catalog RBAC, embedded Web Console UI (`GET /`) with Live Fault Injector, admin audit API, runtime fault injection, native TLS/mTLS listener, `/healthz`, `/readyz`, `/metrics`, and `VectorhouseTestServer`.
- `vectorhouse-vcr`: Token-scrubbing HTTP VCR recorder, mandatory post-scrub leak scanner, and `--strict-diff` conformance replayer (strict equality on both string and integer `error_code`).
- `vectorhoused`: Daemon CLI (`serve --tls`, `init --tls`, `sync`, `query`, `vcr-capture`, `vcr-replay`) with exit codes `0`/`1`/`2`/`3`, graceful shutdown, and `[package.metadata.binstall]`.

## Live Conformance & Secret Safety
- **Live Databricks VCR Fixtures:** 2 scrubbed read-only cassettes (`5` interactions) in `tests/fixtures/live/` (`vector_search_readonly.json` trimmed to 1 public foundation model entry, `vector_search_unauth.json`), plus 4 contract interactions in `tests/fixtures/contract/`. Zero Vector Search or serving endpoints were created during capture.
- **Zero Leaks:** Passed `vectorhoused vcr-replay` and regex secret leak scan (zero tokens, JWTs, AWS keys, signed URLs, emails, or real workspace hostnames).
- **CI Enforcement:** `.github/workflows/ci.yml` runs a live daemon E2E smoke test (Python quickstart, `--strict-diff` VCR replay against both `contract` and `live`, graceful `SIGTERM`, and `init --tls`).

## Trusted Publishing
- GitHub Actions OIDC Trusted Publishing configured on all 5 crates on `crates.io` (`david-engelmann/vectorhouse-local`, workflow `release.yml`, environment `crates-io`).
