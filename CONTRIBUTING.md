# Contributing to vectorhouse-local

Thank you for contributing to `vectorhouse-local`!

## Development Setup
- Rust `1.95.0` or newer (`stable` recommended with `rustfmt` and `clippy`).
- All default tests run 100% offline with zero cloud accounts or credentials required.

## Quality Checks
Before opening a pull request, run:

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
RUSTDOCFLAGS="-D warnings" cargo doc --workspace --no-deps
cargo deny check
```

## Architecture & Security Rules
- Avoid `unwrap()` / `expect()` in library crates outside `#[cfg(test)]`; return typed `thiserror` errors.
- Enforce local OAuth authentication and Unity Catalog RBAC before queries or writes touch index state.
- Never commit tokens, JWTs, signed URLs, AWS keys, emails, or real Databricks workspace hostnames. Run:
  ```bash
  cargo run --bin vectorhoused -- vcr-replay --fixtures tests/fixtures/live
  ```
- Keep macOS CI and release builds isolated in `.github/workflows/macos-advisory.yml` and `.github/workflows/release-macos.yml`.

## License
Contributions are licensed under the MIT License (see [LICENSE](LICENSE)).
