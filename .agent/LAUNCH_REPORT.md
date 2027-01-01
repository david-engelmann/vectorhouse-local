# Launch Report — vectorhouse-local `0.1.0`

- **Date:** 2026-12-30
- **Repository:** `https://github.com/david-engelmann/vectorhouse-local`
- **Commit on `origin/main`:** `8466475` (`feat: implement vectorhouse-local 0.1.0 (vectorhoused)`)
- **GitHub Actions CI:** [Run 52745632101](https://github.com/david-engelmann/vectorhouse-local/actions/runs/52745632101) — **4/4 jobs green**
  - `Supply Chain (cargo-deny)`: passed (47s)
  - `MSRV Check (1.95.0)`: passed (2m6s)
  - `Offline VCR Audit & Secret Leak Scan`: passed (2m24s)
  - `Build, Lint, Test & Docs (ubuntu-latest)`: passed (4m6s)

## Delivered Crates (`0.1.0`, MSRV `1.95.0`, MIT)
- `vectorhouse-index`: Deterministic pure-Rust HNSW + exact ANN index (`cosine`, `dot_product`, `l2`), filtered-recall fallback, SQL-like `filter_string` + Databricks `filters_json` parser/evaluator, BM25 + RRF hybrid search, atomic disk snapshots, and real Delta-Sync reader/watermark tracker over `delta-rs` v1.1.
- `vectorhouse-gateway`: Mosaic AI Gateway `/serving-endpoints` and `/serving-endpoints/{name}/invocations` handler (plus `/api/2.0` aliases), deterministic unit-norm SHA-256 signed projection offline embeddings, mock chat completions, opt-in Ollama pass-through, token-bucket rate limiting, and bounded secret-scrubbed payload audit log.
- `vectorhouse-api`: Wire-compatible Axum REST API with local `POST /oidc/v1/token` OAuth 2.0 JWT issuer (ephemeral CSPRNG key), Unity Catalog RBAC (`401`/`403` Databricks error envelopes), Vector Search endpoints/indexes CRUD, `query`, `upsert-data`, `delete-data`, `sync`, and `/healthz`, `/readyz`, `/metrics`.
- `vectorhouse-vcr`: Token-scrubbing HTTP VCR recorder, mandatory post-scrub leak scanner, and `--strict-diff` conformance replayer.
- `vectorhoused`: Daemon CLI (`serve`, `init`, `sync`, `query`, `vcr-capture`, `vcr-replay`) with exit codes `0`/`1`/`2`/`3` and graceful shutdown.

## Verification Summary
- `cargo fmt --all -- --check`: passed
- `cargo clippy --workspace --all-targets --offline -- -D warnings`: passed (0 warnings; `unwrap_used`, `expect_used`, and `missing_docs` enforced)
- `cargo test --workspace --offline`: **25/25 passed**
  - `vectorhouse-api`: 2 passed (including `proptest` JSON query decoder fuzz)
  - `vectorhouse-gateway`: 4 passed (embeddings, chat/rate limit, audit scrubbing, burst limit)
  - `vectorhouse-index`: 14 passed (metrics, BM25, RRF, HNSW, filters + `proptest` fuzz, persistence, real `delta-rs` v1.1 read/watermark)
  - `vectorhouse-vcr`: 4 passed (planted secret-safety test, `proptest` idempotency, strict-diff, leak rejection)
  - `vectorhoused` (`tests/e2e.rs`): 1 passed (full offline RAG lifecycle, OAuth/RBAC `401`/`403`, `DIRECT_ACCESS`, `DELTA_SYNC` v1 -> `NO_OP` -> v2, Mosaic AI Gateway, `/metrics`, restart persistence)
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline`: passed
- `cargo deny check`: `advisories ok, bans ok, licenses ok, sources ok`
- `cargo package --workspace --allow-dirty --offline --no-verify`: all 5 crates packaged cleanly (not published to crates.io)
- `actionlint`: passed (0 issues)
- CLI exit code checks: invalid usage returned `2`; VCR leak fixture returned `3`; committed `tests/fixtures/live` and `tests/fixtures/contract` audited clean

## Live Databricks Probe Status
- Zero live Vector Search or serving endpoints were created.
- The optional read-only `explorer` CLI auth profile was unavailable (`databricks auth token` / `databricks auth env` returned non-zero), so no live workspace calls were executed and `tests/fixtures/live/` contains no live cassette yet (documented honestly in `COMPATIBILITY.md` and `tests/fixtures/live/README.md`).

## Secret Safety
- Zero tokens, JWTs, AWS keys, signed URLs, emails, or real workspace hostnames appear in committed fixtures, documentation, or this report.
- Verified with both `vectorhoused vcr-replay` and the CI Python regex secret scanner.

## Non-Blocking Notes
- GitHub Actions emitted a minor runner annotation noting `actions/checkout@v4` targets Node.js 20 (forced onto Node.js 24 by GitHub runners). All 4 jobs succeeded; bumping to a Node 24-native checkout tag can be done in a follow-up maintenance commit.
- `vectorhouse-local` is ready for `v0.1.0` tagging and crates.io publication once desired (not published in this run per instructions).
