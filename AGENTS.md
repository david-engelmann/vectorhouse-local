# AGENTS.md — vectorhouse-local

`vectorhouse-local` (`vectorhoused`) is MinIO for Databricks Vector Search & Mosaic AI Gateway — Delta-Sync vector indexes, fast Rust ANN + hybrid search, offline mock embeddings (plus optional Ollama pass-through), and VCR conformance for local dev and CI.

## Workspace Layout
- `crates/vectorhouse-index`: Pure Rust HNSW / exact cosine+dot+L2 ANN index, metadata filter evaluator, hybrid BM25+vector RRF scorer, and Delta-Sync watermark tracker over `delta-rs`.
- `crates/vectorhouse-gateway`: Mosaic AI Gateway OpenAI-compatible `/serving-endpoints/{name}/invocations` handler, deterministic offline embeddings, optional Ollama HTTP pass-through, rate limiting, and scrubbed payload audit log.
- `crates/vectorhouse-api`: Wire-compatible `/api/2.0/vector-search/endpoints`, `/indexes`, `/indexes/{name}/query`, `/indexes/{name}/upsert-data`, `/indexes/{name}/delete-data`, `/indexes/{name}/sync`, plus local `/oidc/v1/token` OAuth 2.0 & UC RBAC.
- `crates/vectorhouse-vcr`: Token-scrubbing HTTP VCR recorder, leak scanner, and `--strict-diff` conformance replayer.
- `crates/vectorhoused`: Main daemon CLI (`serve`, `sync`, `query`, `init`, `vcr-capture`, `vcr-replay`).
