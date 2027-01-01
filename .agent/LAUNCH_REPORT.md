# Launch Report — vectorhouse-local `0.1.0`

- **Date:** 2027-01-01
- **Repository:** `https://github.com/david-engelmann/vectorhouse-local`
- **Product Site:** `https://david-engelmann.github.io/vectorhouse-local/`
- **Interactive Demo:** `https://david-engelmann.github.io/vectorhouse-local/demo.html`

## Delivered Crates (`0.1.0`, MSRV `1.95.0`, MIT)
- `vectorhouse-index`: Deterministic pure-Rust HNSW + exact ANN index (`cosine`, `dot_product`, `l2`), filtered-recall fallback, SQL-like `filter_string` + Databricks `filters_json` parser/evaluator, BM25 + RRF hybrid search, atomic disk snapshots, and real Delta-Sync reader/watermark tracker over `delta-rs` v1.1.
- `vectorhouse-gateway`: Mosaic AI Gateway `/serving-endpoints` and `/serving-endpoints/{name}/invocations` handler (plus `/api/2.0` aliases), deterministic unit-norm SHA-256 signed projection offline embeddings, mock chat completions, opt-in Ollama pass-through, token-bucket rate limiting, and bounded secret-scrubbed payload audit log.
- `vectorhouse-api`: Wire-compatible Axum REST API with local `POST /oidc/v1/token` OAuth 2.0 JWT issuer (ephemeral CSPRNG key), Unity Catalog RBAC (`401`/`403` Databricks error envelopes), Vector Search endpoints/indexes CRUD, `query`, `upsert-data`, `delete-data`, `sync`, embedded Web Console UI (`GET /`), admin scrubbed audit API (`GET /api/2.0/vectorhouse/audit`), `/healthz`, `/readyz`, `/metrics`, and embeddable `VectorhouseTestServer` / `VectorhouseTestServerBuilder`.
- `vectorhouse-vcr`: Token-scrubbing HTTP VCR recorder, mandatory post-scrub leak scanner, and `--strict-diff` conformance replayer.
- `vectorhoused`: Daemon CLI (`serve`, `init`, `sync`, `query`, `vcr-capture`, `vcr-replay`) with exit codes `0`/`1`/`2`/`3`, graceful shutdown, and `[package.metadata.binstall]`.

## Launch Polish & Assets
- Embedded dark-mode Web Console (`GET /`) with live KPIs, OAuth token switcher (`local-admin` / `local-reader` / anonymous), endpoint/index CRUD, `ANN` vs. `HYBRID` query playground, Mosaic AI Gateway playground, scrubbed audit viewer, and copyable Python/Rust/`curl` snippets.
- Product landing page (`site/index.html`) + client-side interactive browser simulator (`site/demo.html`) deployed via GitHub Pages (`.github/workflows/pages.yml`).
- Custom obsidian/orange/teal visuals (zero Databricks logos): `docs/images/hero-banner.png`, `docs/images/architecture.png`, `site/assets/hero-banner.png`, `site/assets/architecture.png`, and `1280x640` `site/assets/og-card.png`.
- Distribution & community files: `docker-compose.yml`, `examples/vectorhouse.toml`, `examples/python_sdk_quickstart.py`, `CODE_OF_CONDUCT.md`, `ROADMAP.md`, `CONTRIBUTING.md`, `SECURITY.md`, `COMPATIBILITY.md`, `CHANGELOG.md`.
- Node 24-native GitHub Actions across `ci.yml`, `macos-advisory.yml`, `release.yml`, `release-macos.yml`, and `pages.yml`.

## Verification Summary
- `actionlint`: passed (0 issues across all 5 workflows)
- `python3 -m py_compile examples/python_sdk_quickstart.py`: passed
- `cargo fmt --all -- --check`: passed
- `cargo clippy --workspace --all-targets --offline -- -D warnings`: passed (0 warnings; `unwrap_used`, `expect_used`, and `missing_docs` enforced)
- `cargo test --workspace --offline`: **26/26 passed**
  - `vectorhouse-api`: 2 passed
  - `vectorhouse-gateway`: 4 passed
  - `vectorhouse-index`: 14 passed
  - `vectorhouse-vcr`: 4 passed
  - `vectorhoused` (`tests/e2e.rs`): 2 passed (full offline RAG lifecycle + Web Console + audit RBAC + restart persistence + `VectorhouseTestServer` in-process harness)
- `RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps --offline`: passed
- `cargo deny check`: `advisories ok, bans ok, licenses ok, sources ok`
- `cargo package --workspace --allow-dirty --offline --no-verify`: all 5 crates packaged cleanly (not published to crates.io)
- VCR audit (`tests/fixtures/live` & `tests/fixtures/contract`): clean (0 leaks)

## Live Databricks Probe Status
- Zero live Vector Search or serving endpoints were created.
- The optional read-only `explorer` CLI auth profile was unavailable during initial release verification, so no live workspace calls were executed (`COMPATIBILITY.md` and `tests/fixtures/live/README.md`).

## Secret Safety
- Zero tokens, JWTs, AWS keys, signed URLs, emails, or real workspace hostnames appear in committed fixtures, docs, site files, or this report.
