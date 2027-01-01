# vectorhouse-local (`vectorhoused`) Product Roadmap

This roadmap tracks how `vectorhouse-local` (`vectorhoused`) evolves from core offline Vector Search & Mosaic AI Gateway parity (`v0.1.1`) into full local RAG and retrieval infrastructure.

> Not affiliated with or endorsed by Databricks.

---

## `v0.1.0` — Core Offline Parity, Web Console & Launch Showcase (Shipped)

- [x] Pure-Rust HNSW + exact ANN index (`cosine`, `dot_product`, `l2`) with deterministic filtered-recall fallback
- [x] SQL-like `filter_string` and Databricks `filters_json` parser/evaluator (`proptest` fuzzed)
- [x] BM25 inverted index + Reciprocal Rank Fusion (RRF) `HYBRID` search
- [x] Real `delta-rs` v1.1 Delta-Sync reader and watermark tracker (`NO_OP` on unchanged version, `INCREMENTAL_CDF`, `INCREMENTAL_APPEND`, automatic `FULL_REFRESH` fallback)
- [x] Sparse query vector scoring (`query_vector_sparse`) and deterministic cross-column reranker (`columns_to_rerank`)
- [x] Local Mosaic AI Gateway `/serving-endpoints` & `/serving-endpoints/{name}/invocations` with deterministic unit-norm offline embeddings, mock chat completions, opt-in Ollama pass-through, token-bucket rate limiting, and scrubbed payload audit log
- [x] Local OAuth 2.0 `/oidc/v1/token` (ephemeral CSPRNG HS256 JWT) & Unity Catalog RBAC (`401`/`403` Databricks error envelopes)
- [x] Native TLS/mTLS listener (`[tls]`, `vectorhoused serve --tls`, `vectorhoused init --tls`)
- [x] Runtime fault injection controller (`GET/POST /api/2.0/vectorhouse/fault`) + Live Fault Injector panel in Web Console
- [x] Token-scrubbing HTTP VCR recorder, leak scanner, and `--strict-diff` conformance replayer
- [x] Embedded Web Console UI (`/`), Prometheus `/metrics`, `/healthz`, `/readyz`, admin audit API (`/api/2.0/vectorhouse/audit`)
- [x] Embeddable Rust test harness (`VectorhouseTestServer`), Python quickstart, Docker Compose, `cargo-binstall` metadata, crates.io release, and interactive browser demo (`site/demo.html`)

---

## `v0.1.1` — Live Databricks Wire Parity & Strict VCR CI (Shipped)

- [x] Scrubbed live read-only Databricks VCR capture (2 cassettes, 5 interactions, zero spend, zero leaks)
- [x] Exact wire parity: integer `error_code: 401` + `WWW-Authenticate: Bearer realm="DatabricksRealm"`, `404 NOT_FOUND` for missing VS endpoints, `404 RESOURCE_DOES_NOT_EXIST` for missing indexes/serving endpoints, Google RPC `RequestInfo` `details`, and serving-endpoint `capabilities` / `config.served_entities` / `permission_level`
- [x] In-process E2E strict-diff VCR conformance test + live daemon CI smoke test (Python quickstart, `--strict-diff` replay against `contract` & `live`, graceful `SIGTERM`, `init --tls`)
- [x] Zero-secret `crates.io` OIDC Trusted Publishing across all 5 workspace crates

---

## `v0.2.0` — Multi-SDK Matrix & Neural Reranking

- [ ] Automated CI matrix testing official `databricks-vectorsearch` and `databricks-sdk` clients against `vectorhoused`
- [ ] Configurable neural reranker pass-through (Ollama/local HTTP) alongside deterministic `columns_to_rerank`

---

## `v0.3.0` — Performance & Multi-SDK CI Matrix

- [ ] SIMD-accelerated distance kernels (`AVX2` / `NEON`) for cosine, dot-product, and L2 scoring
- [ ] Memory-mapped (`mmap`) disk-backed HNSW graph storage for large local indexes
- [ ] Automated CI matrix testing official `databricks-vectorsearch` and `databricks-sdk` clients against `vectorhoused`

---

## `v1.0.0` — Stable Local Retrieval Infrastructure

- [ ] SemVer 1.0 API & wire contract stability guarantees across workspace crates
- [ ] Homebrew formula (`brew install vectorhoused`) and Testcontainers modules (Rust, Python, Go)
- [ ] Continuous recall, latency, and memory regression benchmark suite
