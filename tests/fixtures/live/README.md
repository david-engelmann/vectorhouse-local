# Live Databricks VCR Fixtures

No live Databricks workspace cassette is committed in `v0.1.0`. During release verification, the optional read-only `explorer` CLI auth profile was unavailable (`databricks auth token` / `databricks auth env` returned non-zero), so zero live workspace calls were executed and zero Vector Search or serving endpoints were created.

To capture scrubbed read-only conformance fixtures when a workspace profile is authenticated:

```bash
export DATABRICKS_HOST="https://<your-workspace>"
export DATABRICKS_TOKEN="<short-lived-token>"
vectorhoused vcr-capture --out tests/fixtures/live --file vector_search_readonly.json
vectorhoused vcr-replay --fixtures tests/fixtures/live
```

`vectorhoused vcr-capture` automatically scrubs tokens, JWTs, AWS keys, signed URLs, emails, and workspace hostnames and refuses to save any cassette that fails the post-scrub leak scan.

See [../../COMPATIBILITY.md](../../COMPATIBILITY.md) for current wire-compatibility status.
