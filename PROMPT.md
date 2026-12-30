# PROMPT.md — vectorhouse-local: launch-ready 0.1.0

You own `/Users/david/personal/databricks-explorer/vectorhouse-local` (`https://github.com/david-engelmann/vectorhouse-local`).

## Goal
Build and ship a clean, launch-ready **`0.1.0`** of `vectorhouse-local` (`vectorhoused`) — MinIO for Databricks Vector Search & Mosaic AI Gateway. Teams should be able to point `databricks-vectorsearch` / Databricks SDK clients at `http://127.0.0.1:8084` for offline RAG development and CI.

## Environment & Ground Rules
- **Rust toolchain:** macOS — always start cargo/rustc shell commands with `export PATH="$HOME/.cargo/bin:$PATH"`.
- **GitHub CLI:** prefix `gh` commands with `export PATH="/opt/homebrew/bin:$PATH"`.
- **Live Databricks (optional single tiny capture session ONLY if supported on trial workspace):**
  - Workspace: `https://dbc-c794b2b2-01dc.cloud.databricks.com` (ID `7474650857898981`, CLI profile `explorer`, shared warehouse `explorer-wh` ID `569bedf228f62f15` — **never stop it**!).
  - Namespace: ONLY `workspace.vectorhouse_vcr_capture` — tear everything down when finished and confirm with a `SHOW` / `list` command.
  - **Spend discipline:** DO NOT create expensive Vector Search endpoints or serving endpoints that stay running and burn credits! Only probe read-only API error/shape endpoints (e.g., list endpoints/indexes, 404/400/401/403 response JSON shapes) unless checking that a serverless endpoint fits cleanly and tearing it down immediately in the same command. If Vector Search endpoints aren't enabled or cost too much on the trial workspace, document that honestly in `COMPATIBILITY.md` and capture real API list/error shapes instead.
  - **Secrets:** Never print, paste, or commit tokens, JWTs, or workspace hostnames. Fetch tokens inline via env vars; run your scrubber & leak check on every captured fixture.
- Read `AGENTS.md`, `SPEC.md`, and `.agent/rules/00-architecture.md` first.
- Do NOT publish to crates.io yet (ensure `cargo package --workspace --allow-dirty` succeeds). Commit cleanly and push to `origin main` with green GitHub Actions CI.

## Milestones (execute autonomously in order)
1. **Scaffold Cargo workspace (`0.1.0`, MSRV `1.95.0`, MIT):** `vectorhouse-index`, `vectorhouse-gateway`, `vectorhouse-api`, `vectorhouse-vcr`, `vectorhoused` + `deny.toml` + complete crates.io metadata.
2. **Core Engine (`vectorhouse-index` & `vectorhouse-gateway`):**
   - Pure Rust ANN index (exact cosine/dot/L2 + fast HNSW graph), metadata filter parser/evaluator (`=`, `!=`, `<`, `<=`, `>`, `>=`, `IN`, `AND`/`OR`), hybrid BM25 + vector RRF ranking, persistence to disk, and real Delta-Sync reader via `delta-rs`.
   - Mosaic AI Gateway `/serving-endpoints/{name}/invocations` with deterministic hash/projection offline embeddings (unit-norm, reproducible), mock chat completions, optional Ollama pass-through flag, and per-endpoint rate limit/payload audit.
   - `proptest` fuzzing on filter parser, JSON query decoder, and secret scrubber.
3. **Wire-Compatible REST API (`vectorhouse-api`) & VCR (`vectorhouse-vcr`):**
   - Local `/oidc/v1/token` + UC RBAC checks (`401`/`403` shapes with `error_code`, `message`, `error_id`/`request_id`).
   - Full Vector Search endpoints/indexes CRUD + `query` (`ANN` & `HYBRID`) + `upsert-data` + `delete-data` + `sync`.
   - Token-scrubbing VCR recorder/replayer + secret-safety test planting fake tokens, JWTs, AWS keys, signed URLs, emails, and workspace hosts.
4. **End-to-End Tests & Conformance:**
   - Offline e2e tests covering create endpoint -> create `DIRECT_ACCESS` & `DELTA_SYNC` indexes -> upsert/sync real Delta table via `delta-rs` -> `ANN` & `HYBRID` filtered queries -> delete -> unauthorized `401`/`403` -> AI Gateway embeddings + chat -> restart persistence.
   - Optional quick read-only Databricks API probe (max 1 session, zero long-running endpoints) saved scrubbed to `tests/fixtures/live/` and verified via `vcr-replay --strict-diff`.
5. **Polish, CI & Verification:**
   - `.github/workflows/ci.yml` (Ubuntu), `macos-advisory.yml` (`schedule` + `workflow_dispatch`), `release.yml`, `release-macos.yml`. Lint with `actionlint`.
   - `README.md`, `CHANGELOG.md`, `COMPATIBILITY.md`, `CONTRIBUTING.md`, `SECURITY.md` (include `"Not affiliated with or endorsed by Databricks."` and `Part of localhouse.dev` links).
   - Prove clean `cargo fmt --all -- --check`, `cargo clippy --workspace --all-targets -- -D warnings`, `cargo test --workspace`, `cargo doc --workspace --no-deps`, `cargo deny check`, `cargo package --workspace --allow-dirty`.
   - Commit & push to `origin main`, verify GitHub Actions CI green, and write `.agent/LAUNCH_REPORT.md`.
