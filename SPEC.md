# SPEC.md — vectorhouse-local

## Goal
Wire-compatible local Databricks Vector Search & Mosaic AI Gateway daemon (`vectorhoused`) enabling teams to test RAG pipelines, vector queries, hybrid search, Delta-Sync updates, and serving-endpoint invocations completely offline in CI.

## Wire Endpoints (default bind `127.0.0.1:8084`)
- **OAuth & RBAC:** `POST /oidc/v1/token` (synthetic local principals + `401`/`403` shapes matching Databricks).
- **Vector Search Endpoints:**
  - `GET/POST /api/2.0/vector-search/endpoints`
  - `GET/DELETE /api/2.0/vector-search/endpoints/{name}`
- **Vector Search Indexes:**
  - `GET/POST /api/2.0/vector-search/indexes`
  - `GET/DELETE /api/2.0/vector-search/indexes/{index_name}`
  - `POST /api/2.0/vector-search/indexes/{index_name}/query` (`query_text`, `query_vector`, `query_type`: `ANN|HYBRID`, `num_results`, `columns`, `filters_json` / `filter_string`, `score_threshold`)
  - `POST /api/2.0/vector-search/indexes/{index_name}/upsert-data`
  - `POST /api/2.0/vector-search/indexes/{index_name}/delete-data`
  - `POST /api/2.0/vector-search/indexes/{index_name}/sync` (triggers real Delta table read via `delta-rs` for `DELTA_SYNC` indexes!)
- **Mosaic AI Gateway / Serving Endpoints:**
  - `POST /serving-endpoints/{name}/invocations` (embeddings + chat completions deterministic offline mock or optional Ollama pass-through)
  - `GET /serving-endpoints`
- **Observability:** `GET /healthz`, `GET /readyz`, `GET /metrics`.

## CLI Subcommands (`vectorhoused`)
- `serve [--config vectorhouse.toml] [--bind 127.0.0.1:8084]`
- `init [--out vectorhouse.toml]`
- `sync --index <full_name> [--config ...]`
- `query --index <full_name> --text "..." [--num-results 5] [--hybrid]`
- `vcr-capture` / `vcr-replay --fixtures tests/fixtures/live [--strict-diff]`

## Exit Codes
- `0`: Success · `1`: Runtime/config/storage error · `2`: Invalid CLI usage · `3`: VCR leak-audit or strict-diff failure

## Out of Scope (v0.1.0)
- Distributed sharded ANN clusters, GPU-accelerated embedding inference inside Rust, or cloud Unity Catalog lineage.
