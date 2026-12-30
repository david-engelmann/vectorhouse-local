# Security Policy

## Supported Versions
| Version | Supported |
| ------- | --------- |
| `0.1.x` | Yes       |

## Secret Safety & Local Credentials
`vectorhouse-local` is designed for offline development and CI.
- **Never** configure real Databricks personal access tokens, OAuth client secrets, or live workspace hostnames in `vectorhouse.toml`, cassettes, logs, or pull requests.
- By default (`auth.mode = "enforced"`), `vectorhoused` generates an ephemeral CSPRNG HS256 JWT signing key at startup and enforces Unity Catalog RBAC before requests touch index state.
- Unauthenticated development mode (`--dev-open` or `auth.mode = "dev_open"`) must only be used on loopback interfaces (`127.0.0.1`).
- `vectorhouse-vcr` automatically scrubs tokens, JWTs, AWS keys, signed URLs, emails, and Databricks workspace hosts and refuses to write any cassette that fails the post-scrub leak scan.
- CI runs `vectorhoused vcr-replay --fixtures tests/fixtures/live` plus an independent regex secret scan on every push and pull request.

## Reporting a Vulnerability
Please report security issues privately via GitHub Security Advisories on `https://github.com/david-engelmann/vectorhouse-local/security/advisories/new` rather than opening a public issue. Include reproduction steps and affected version; we will respond promptly with triage and remediation status.
