---
trigger: always_on
---
# Architecture Rules for vectorhouse-local

- Treat `vectorhoused` as production-grade, MinIO-style self-hosted infrastructure (bounded memory channels, graceful shutdown, deterministic indexing, real Delta reads via `delta-rs`, structured `tracing`), never a flimsy mock.
- Enforce local authentication and Unity Catalog RBAC before queries/writes touch index state. Unauthorized principals must return realistic 401/403 JSON responses matching Databricks.
- Avoid `unwrap()` / `expect()` in library crates outside tests. Return typed errors via `thiserror`.
- Keep all default tests 100% offline with zero cloud accounts required.
- Secret safety: never print, write, or commit tokens, secrets, JWTs, signed URLs, or workspace hosts in chat, files, cassettes, logs, or commits. Enforce a scrubber and leak check in CI.
- CI hygiene: isolate `macos-latest` CI and release builds into `.github/workflows/macos-advisory.yml` and `.github/workflows/release-macos.yml` (`schedule` + `workflow_dispatch` only) so hosted macOS runner cancellations never turn `main` red or block Linux/crates.io releases.
- Never include Databricks logos. Always include `"Not affiliated with or endorsed by Databricks."` in `README.md`.
